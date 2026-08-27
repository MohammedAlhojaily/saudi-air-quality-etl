import requests
import json
from datetime import datetime

cities = {
    "Riyadh": (24.7136, 46.6753),
    "Jeddah": (21.4858, 39.1925),
    "Makkah": (21.3891, 39.8579),
    "Medina": (24.5247, 39.5692),
    "Dammam": (26.4207, 50.0888),
    "Khobar": (26.2172, 50.1971),
    "Abha": (18.2164, 42.5053),
    "Tabuk": (28.3838, 36.5662),
    "Taif": (21.2703, 40.4158),
    "Buraydah": (26.3592, 43.9818),
}

hourly_fields = ",".join([
    "pm10",
    "pm2_5",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "sulphur_dioxide",
    "ozone",
    "dust",
    "us_aqi"
])

today = datetime.now().strftime("%Y-%m-%d")

all_data = {}

for city, (latitude, longitude) in cities.items():
    url = "https://air-quality-api.open-meteo.com/v1/air-quality"

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": hourly_fields,
        "timezone": "Asia/Riyadh",
        "forecast_days": 1
    }

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()

    all_data[city] = response.json()
    print(f"Fetched {city}")

output_file = f"data/raw/air_quality_{today}.json"

with open(output_file, "w") as f:
    json.dump(all_data, f, indent=2)

print(f"\nSaved raw data to {output_file}")
print(f"Cities fetched: {len(all_data)}")
