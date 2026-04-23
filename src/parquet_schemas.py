import pyarrow.parquet as pq
import os

PARQUET_FILES = [
    "yellow_tripdata_2017-05.parquet",
    "yellow_tripdata_2018-05.parquet",
    "yellow_tripdata_2019-05.parquet",
]

def main():
    print("=" * 70)
    print("PARQUET FILE SCHEMAS")
    print("=" * 70)

    for file_name in PARQUET_FILES:
        if not os.path.exists(file_name):
            print(f"\n[WARNING] File not found: {file_name}\n")
            continue

        schema = pq.read_schema(file_name)

        print(f"\n{'─' * 70}")
        print(f"File: {file_name}")
        print(f"Columns: {len(schema)}")
        print(f"{'─' * 70}")
        print(f"{'Column Name':<35} {'Data Type'}")
        print(f"{'─' * 35} {'─' * 30}")

        for field in schema:
            print(f"{field.name:<35} {field.type}")

    print(f"\n{'=' * 70}")
    print("Done.")

if __name__ == "__main__":
    main()
