import csv
import time
from datetime import date

import requests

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


toutes_les_lignes = []

for pays in PAYS:
    for indicateur in INDICATEURS:
        lignes = appeler_api(pays, indicateur)
        print(pays, indicateur, len(lignes), "lignes")
        toutes_les_lignes.extend(lignes)

lignes_propres = transformer(toutes_les_lignes, date.today().isoformat())
ecrire_csv(lignes_propres, "indicators.csv")
print("CSV écrit :", len(lignes_propres), "lignes")