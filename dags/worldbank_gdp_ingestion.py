import csv
import time
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)

PROJECT_ID = "worldbank-hafsa"  
BUCKET = f"{PROJECT_ID}-worldbank-raw"
REGION = "europe-west9"

PAYS = ["MAR", "TUN", "DZA", "EGY", "FRA"]
INDICATEURS = [
    "NY.GDP.MKTP.CD",
    "FP.CPI.TOTL.ZG",
    "SP.POP.TOTL",
    "SL.UEM.TOTL.ZS",
    "SP.DYN.LE00.IN",
]
COLONNES = [
    "country_code",
    "country_name",
    "indicator_code",
    "indicator_label",
    "year",
    "value",
    "load_date",
]
SCHEMA_BIGQUERY = [
    {"name": "country_code", "type": "STRING", "mode": "NULLABLE"},
    {"name": "country_name", "type": "STRING", "mode": "NULLABLE"},
    {"name": "indicator_code", "type": "STRING", "mode": "NULLABLE"},
    {"name": "indicator_label", "type": "STRING", "mode": "NULLABLE"},
    {"name": "year", "type": "INTEGER", "mode": "NULLABLE"},
    {"name": "value", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "load_date", "type": "DATE", "mode": "NULLABLE"},
]


def appeler_api(country, indicator, essais=3):
    url = f"https://api.worldbank.org/v2/country/{country}/indicator/{indicator}"
    params = {"format": "json", "per_page": 1000, "date": "2015:2024"}

    for essai in range(1, essais + 1):
        try:
            response = requests.get(url, params=params, timeout=60)
            response.raise_for_status()
            break
        except requests.exceptions.RequestException as erreur:
            print(f"  essai {essai}/{essais} raté : {type(erreur).__name__}")
            if essai == essais:
                raise
            time.sleep(5)

    data = response.json()
    if "message" in data[0]:
        raise ValueError(f"Erreur API World Bank : {data[0]['message']}")

    return data[1]


def transformer(lignes_api, load_date):
    resultat = []
    for ligne in lignes_api:
        resultat.append(
            {
                "country_code": ligne["countryiso3code"],
                "country_name": ligne["country"]["value"],
                "indicator_code": ligne["indicator"]["id"],
                "indicator_label": ligne["indicator"]["value"],
                "year": int(ligne["date"]),
                "value": ligne["value"],
                "load_date": load_date,
            }
        )
    return resultat


def ecrire_csv(lignes, chemin):
    with open(chemin, "w", newline="", encoding="utf-8") as fichier:
        writer = csv.DictWriter(fichier, fieldnames=COLONNES)
        writer.writeheader()
        writer.writerows(lignes)


def extract_and_upload_to_gcs(ds, **_):
    from google.cloud import storage

    toutes_les_lignes = []
    for pays in PAYS:
        for indicateur in INDICATEURS:
            toutes_les_lignes.extend(appeler_api(pays, indicateur))

    lignes_propres = transformer(toutes_les_lignes, ds)
    if not lignes_propres:
        raise ValueError("Aucune ligne extraite : on s'arrête avant l'upload.")

    chemin_local = f"/tmp/indicators_{ds}.csv"
    ecrire_csv(lignes_propres, chemin_local)

    chemin_gcs = f"worldbank/{ds}/indicators.csv"
    client = storage.Client()
    client.bucket(BUCKET).blob(chemin_gcs).upload_from_filename(chemin_local)
    print(f"Upload terminé : gs://{BUCKET}/{chemin_gcs} ({len(lignes_propres)} lignes)")


def controle_qualite(ds, **_):
    from google.cloud import storage

    chemin_gcs = f"worldbank/{ds}/indicators.csv"
    contenu = storage.Client().bucket(BUCKET).blob(chemin_gcs).download_as_text()
    lignes = list(csv.DictReader(contenu.splitlines()))

    pays_trouves = {ligne["country_code"] for ligne in lignes}
    pays_manquants = set(PAYS) - pays_trouves
    if pays_manquants:
        raise ValueError(f"Contrôle qualité raté : pays sans données : {pays_manquants}")

    print(f"Contrôle qualité OK : {len(lignes)} lignes, {len(pays_trouves)} pays.")

with DAG(
    dag_id="worldbank_gdp_ingestion",
    description="World Bank API -> Cloud Storage (raw) -> BigQuery",
    schedule="@weekly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={
        "owner": "data-eng-bootcamp",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["worldbank", "bootcamp"],
) as dag:

    extract_and_upload = PythonOperator(
        task_id="extract_and_upload",
        python_callable=extract_and_upload_to_gcs,
    )
    
    controle_qualite_task = PythonOperator(
        task_id="controle_qualite",
        python_callable=controle_qualite,
    )

    load_to_bigquery = GCSToBigQueryOperator(
        task_id="load_to_bigquery",
        bucket=BUCKET,
        source_objects=["worldbank/{{ ds }}/indicators.csv"],
        destination_project_dataset_table=f"{PROJECT_ID}.raw_worldbank.indicators",
        schema_fields=SCHEMA_BIGQUERY,
        write_disposition="WRITE_TRUNCATE",
        source_format="CSV",
        skip_leading_rows=1,
        location=REGION,
        time_partitioning={"type": "DAY", "field": "load_date"},
        cluster_fields=["country_code"],
    )

    extract_and_upload >> controle_qualite_task >> load_to_bigquery
