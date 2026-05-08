"""Generate sample TV advertising broadcast data for testing and demos."""

import csv
import random
from datetime import datetime, timedelta


CHANNELS = [
    "RTL", "ProSieben", "SAT.1", "VOX", "ZDF",
    "ARD", "Kabel Eins", "RTL Zwei", "Sport1", "DMAX"
]

ADVERTISERS = [
    "BMW", "Mercedes-Benz", "Deutsche Telekom", "Lidl", "ALDI",
    "Samsung", "Apple", "Amazon", "Volkswagen", "Siemens",
    "Henkel", "Nivea", "Adidas", "Lufthansa", "Deutsche Bahn",
    "McDonalds", "CocaCola", "Pepsi", "Nestle", "Unilever"
]

GENRES = [
    "entertainment", "news", "sports", "movie",
    "documentary", "reality", "series", "kids"
]


def generate_sample_data(num_records=5000, output_path="data/sample_broadcasts.csv"):
    """Generate realistic TV advertising broadcast records."""
    base_date = datetime(2025, 1, 1)
    records = []

    for i in range(num_records):
        broadcast_date = base_date + timedelta(days=random.randint(0, 90))
        hour = random.choices(
            range(24),
            weights=[1, 1, 1, 1, 1, 2, 3, 4, 5, 5, 5, 5,
                     5, 5, 5, 5, 6, 8, 10, 10, 9, 7, 4, 2],
            k=1
        )[0]
        minute = random.randint(0, 59)
        second = random.randint(0, 59)

        channel = random.choice(CHANNELS)
        genre = random.choice(GENRES)
        duration = random.choices(
            [15, 20, 30, 45, 60],
            weights=[30, 25, 25, 10, 10],
            k=1
        )[0]

        base_cpm = random.uniform(5.0, 45.0)
        if 17 <= hour < 23:
            base_cpm *= random.uniform(1.5, 2.5)
        if genre == "sports":
            base_cpm *= random.uniform(1.3, 1.8)

        impressions = random.randint(50000, 5000000)
        spend = round((impressions / 1000) * base_cpm, 2)

        record = {
            "broadcast_id": f"BC-{i + 1:06d}",
            "channel": channel,
            "advertiser": random.choice(ADVERTISERS),
            "broadcast_date": broadcast_date.strftime("%Y-%m-%d"),
            "start_time": f"{hour:02d}:{minute:02d}:{second:02d}",
            "duration_seconds": duration,
            "spend_eur": spend,
            "impressions": impressions,
            "genre": genre,
            "region": random.choice(["DACH", "DACH", "DACH", "EU", "Global"]),
        }
        records.append(record)

    # inject some dirty data for quality check testing
    for _ in range(50):
        dirty = random.choice(records).copy()
        dirty_type = random.choice(["null_channel", "negative_spend", "zero_duration", "duplicate"])
        if dirty_type == "null_channel":
            dirty["channel"] = ""
        elif dirty_type == "negative_spend":
            dirty["spend_eur"] = -abs(float(dirty["spend_eur"]))
        elif dirty_type == "zero_duration":
            dirty["duration_seconds"] = 0
        elif dirty_type == "duplicate":
            pass  # exact duplicate
        records.append(dirty)

    random.shuffle(records)

    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)

    print(f"Generated {len(records)} records at {output_path}")
    return output_path


if __name__ == "__main__":
    generate_sample_data()
