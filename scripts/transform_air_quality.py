import json
import csv
from datetime import datetime

today = datetime.now().strftime("%Y-%m-%d")

input_file = f"data/raw/air_quality_{today}.json"
output_file = f"data/processed/air_quality_{today}.csv"

with open(input_file, "r") as f:
    data = json.load(f)

columns = [
    "city",
    "latitude",
    "longitude",
    "observation_time",
    "pm10",
    "pm2_5",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "sulphur_dioxide",
    "ozone",
    "dust",
    "us_aqi",
    "event_date"
]

row_count = 0

with open(output_file, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(columns)

    for city, city_data in data.items():
        hourly = city_data.get("hourly", {})
        times = hourly.get("time", [])

        for i, observation_time in enumerate(times):
            writer.writerow([
                city,
                city_data.get("latitude"),
                city_data.get("longitude"),
                observation_time,
                hourly.get("pm10", [None] * len(times))[i],
                hourly.get("pm2_5", [None] * len(times))[i],
                hourly.get("carbon_monoxide", [None] * len(times))[i],
                hourly.get("nitrogen_dioxide", [None] * len(times))[i],
                hourly.get("sulphur_dioxide", [None] * len(times))[i],
                hourly.get("ozone", [None] * len(times))[i],
                hourly.get("dust", [None] * len(times))[i],
                hourly.get("us_aqi", [None] * len(times))[i],
                today
            ])

            row_count += 1

print(f"Saved transformed data to {output_file}")
print(f"Rows written: {row_count}")
