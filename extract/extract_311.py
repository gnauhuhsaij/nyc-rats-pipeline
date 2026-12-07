import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from dotenv import load_dotenv
import os
import pandas as pd
from snowflake_utils import get_connection, merge_dataframe
from datetime import datetime, timedelta

START_DATE = "2020-01-01T00:00:00"
OVERLAP_DAYS = 3
COLUMNS = [
    "unique_key", "created_date", "closed_date", "complaint_type", "descriptor",
    "incident_zip", "borough", "latitude", "longitude", "status",
]

load_dotenv()
key_id = os.getenv("SOCRATA_KEY_ID")
key_secret = os.getenv("SOCRATA_KEY_SECRET")
PAGE_SIZE = 50000
url = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"

def get_since(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT MAX(created_date) FROM RAW.RAT_COMPLAINTS_311")
        (max_created,) = cur.fetchone()

    if max_created is None:
        return START_DATE

    latest = datetime.fromisoformat(max_created)
    since = latest - timedelta(days=OVERLAP_DAYS)
    return since.strftime("%Y-%m-%dT%H:%M:%S")

def make_session():
    session = requests.Session()
    if key_id and key_secret:
        session.auth = (key_id, key_secret)
    session.headers.update({"User-Agent": f"NU-FinalProject"})
    retry = Retry(
        total=5, backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"], respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session

def month_windows(since):
    start = datetime.fromisoformat(since)
    now = datetime.now()
    while start < now:
        next_month = (start.replace(day=1) + timedelta(days=32)).replace(day=1)
        yield start, next_month
        start = next_month

def fetch_complaints(session, start, end):
    offset = 0
    response_data = []
    while True:
        params = {
            "$limit": PAGE_SIZE,
            "$where": f"complaint_type='Rodent' AND created_date >= '{start}' AND created_date < '{end}'",
            "$select": "unique_key,created_date,closed_date,complaint_type,descriptor,incident_zip,borough,latitude,longitude,status",
            "$order": ":id",
            "$offset": offset,
        }
        offset += PAGE_SIZE
        response = session.get(url, timeout=60, params=params)
        response.raise_for_status()
        page = response.json()
        response_data.extend(page)
        print(f"Fetched {len(response_data)} rows so far...")
        if len(page) < PAGE_SIZE:
            break
    return response_data

def to_dataframe(rows):
    df = pd.DataFrame(rows)              
    df = df.reindex(columns=COLUMNS)
    df = df.astype("string") 
    df.columns = [c.upper() for c in df.columns]
    return df

if __name__ == "__main__":
    conn = get_connection()
    try:
        since = get_since(conn)
        print(f"Fetching complaints since {since}")
        session = make_session()

        for start, end in month_windows(since):
            start_str = start.strftime("%Y-%m-%dT%H:%M:%S")
            end_str = end.strftime("%Y-%m-%dT%H:%M:%S")
            complaints = fetch_complaints(session, start_str, end_str)
            df = to_dataframe(complaints)
            print(f"{start_str[:10]} → {end_str[:10]}: {len(df)} rows")
            merge_dataframe(conn, df, "RAT_COMPLAINTS_311", ["UNIQUE_KEY"])
    finally:
        conn.close()