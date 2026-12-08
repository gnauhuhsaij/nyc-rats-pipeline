import csv
from pathlib import Path

import requests
from dotenv import load_dotenv
import os
from snowflake_utils import get_connection

load_dotenv()
CENSUS_URL = "https://api.census.gov/data/2023/acs/acs5"
OUTPUT = Path(__file__).resolve().parents[1] / "dbt" / "nyc_rats" / "seeds" / "zip_population.csv"

NYC_PREFIXES = ("100", "101", "102", "103", "104", "110", "111", "112", "113", "114", "116")


def fetch_population():
    params = {"get": "B01003_001E", "for": "zip code tabulation area:*", "key": os.getenv("CENSUS_API_KEY"),}
    response = requests.get(CENSUS_URL, params=params, timeout=120)
    response.raise_for_status()
    rows = response.json()
    return {zcta: int(pop) for pop, zcta in rows[1:] if pop and int(pop) > 0}


def nyc_zips_in_data(conn):
    sql = """
        SELECT DISTINCT incident_zip FROM RAW.RAT_COMPLAINTS_311
        UNION
        SELECT DISTINCT zip_code FROM RAW.RODENT_INSPECTIONS
    """
    with conn.cursor() as cur:
        cur.execute(sql)
        return {
            z for (z,) in cur.fetchall()
            if z and len(z) == 5 and z.isdigit() and z.startswith(NYC_PREFIXES)
        }


if __name__ == "__main__":
    population = fetch_population()
    conn = get_connection()
    try:
        zips = nyc_zips_in_data(conn)
    finally:
        conn.close()

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["zip_code", "population"])
        for z in sorted(zips):
            if z in population:
                writer.writerow([z, population[z]])

    print(f"Wrote {OUTPUT}")
    print(f"{len(zips)} NYC ZIPs in data, {sum(z in population for z in zips)} with population")

    