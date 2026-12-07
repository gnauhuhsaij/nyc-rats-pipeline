from datetime import date, timedelta

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from snowflake_utils import get_connection, merge_dataframe

URL = "https://archive-api.open-meteo.com/v1/archive"
START_DATE = "2020-01-01"
ARCHIVE_LAG_DAYS = 6

LATITUDE = 40.7829
LONGITUDE = -73.9654

DAILY_VARS = [
    "temperature_2m_mean",
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
]

def make_session():
    session = requests.Session()
    retry = Retry(
        total=5, backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def fetch_weather(session):
    end_date = date.today() - timedelta(days=ARCHIVE_LAG_DAYS)
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": START_DATE,
        "end_date": end_date.isoformat(),
        "daily": ",".join(DAILY_VARS),
        "timezone": "America/New_York",
        "temperature_unit": "fahrenheit",
        "precipitation_unit": "inch",
    }
    response = session.get(URL, params=params, timeout=120)
    response.raise_for_status()
    return response.json()["daily"]

def to_dataframe(daily):
    df = pd.DataFrame(daily)                        # 列表字典 → 表格
    df = df.rename(columns={"time": "weather_date"})
    df = df[["weather_date"] + DAILY_VARS]          # 固定列的顺序
    df = df.astype("string")
    df.columns = [c.upper() for c in df.columns]
    return df

if __name__ == "__main__":
    session = make_session()
    daily = fetch_weather(session)
    df = to_dataframe(daily)
    print(f"Fetched {len(df)} days: {df['WEATHER_DATE'].min()} → {df['WEATHER_DATE'].max()}")

    conn = get_connection()
    try:
        merge_dataframe(conn, df, "WEATHER_DAILY", ["WEATHER_DATE"])
    finally:
        conn.close()