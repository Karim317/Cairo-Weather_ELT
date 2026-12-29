
import requests
import duckdb

from datetime import datetime
from pathlib import Path
from pydantic import BaseModel, Field, ConfigDict


# --------------------------------
# 1. Configuration
# --------------------------------

LATITUDE = 30.0444
LONGITUDE = 31.2357
CITY = "Cairo"

API_URL = "https://api.open-meteo.com/v1/forecast"

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / "data" / "weather.duckdb"


# --------------------------------
# 2. Data validation
# --------------------------------

class WeatherRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    city: str
    weather_date: datetime
    temperature: float
    humidity: int = Field(ge=0, le=100)
    precipitation: float = Field(ge=0)
    wind_speed: float = Field(ge=0)


# --------------------------------
# 3. Extract weather data
# --------------------------------

def extract_weather():

    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "hourly": [
            "temperature_2m",
            "relative_humidity_2m",
            "precipitation",
            "wind_speed_10m"
        ],
        "past_days": 2,
        "forecast_days": 1,
        "timezone": "Africa/Cairo"
    }

    response = requests.get(
        API_URL,
        params=params,
        timeout=30
    )

    response.raise_for_status()

    return response.json()


# --------------------------------
# 4. Transform and validate
# --------------------------------

def validate_weather(data):

    hourly = data["hourly"]

    records = []

    for i, timestamp in enumerate(hourly["time"]):

        record = WeatherRecord(
            city=CITY,
            weather_date=datetime.fromisoformat(timestamp),
            temperature=hourly["temperature_2m"][i],
            humidity=hourly["relative_humidity_2m"][i],
            precipitation=hourly["precipitation"][i],
            wind_speed=hourly["wind_speed_10m"][i]
        )

        records.append(record)

    return records


# --------------------------------
# 5. Load into DuckDB
# --------------------------------

def load_weather(records):

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(DB_PATH))

    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_weather (
            city VARCHAR,
            weather_date TIMESTAMP,
            temperature DOUBLE,
            humidity INTEGER,
            precipitation DOUBLE,
            wind_speed DOUBLE,
            PRIMARY KEY (city, weather_date)
        )
    """)

    for record in records:

        con.execute("""
            INSERT OR REPLACE INTO raw_weather
            VALUES (?, ?, ?, ?, ?, ?)
        """, [
            record.city,
            record.weather_date,
            record.temperature,
            record.humidity,
            record.precipitation,
            record.wind_speed
        ])

    con.close()


# --------------------------------
# 6. Run the pipeline
# --------------------------------

def main():

    print("Starting Cairo Weather ELT...")

    data = extract_weather()

    records = validate_weather(data)

    load_weather(records)

    print(f"Successfully loaded {len(records)} weather records.")

    print(f"DuckDB database: {DB_PATH}")


if __name__ == "__main__":
    main()



