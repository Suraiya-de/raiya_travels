"""Load fare CSVs into the raw schema, append-only (the "L" of ELT).

Usage:  python scripts/load_raw.py [file.csv ...]
No arguments = load every CSV in data/ (NorthStar) and data/online/ (AeroLink).
A file is routed by its header: sale_id -> raw.northstar_fares, order_id -> raw.aerolink_fares.
Connection settings come from the RAIYA_DB_* environment variables.
"""
import csv
import os
import sys
from pathlib import Path

import psycopg2

TABLES = {
    "sale_id": ("raw.northstar_fares", ["sale_id", "sale_date", "amount"]),
    "order_id": ("raw.aerolink_fares", ["order_id", "order_date", "total"]),
}


def connect():
    return psycopg2.connect(
        host=os.environ.get("RAIYA_DB_HOST", "localhost"),
        port=os.environ.get("RAIYA_DB_PORT", "5432"),
        dbname=os.environ.get("RAIYA_DB_NAME", "raiya_travels"),
        user=os.environ.get("RAIYA_DB_USER", "raiya_travels"),
        password=os.environ["RAIYA_DB_PASSWORD"],
    )


def main(paths):
    root = Path(__file__).resolve().parent.parent
    files = [Path(p) for p in paths] or sorted(root.glob("data/*.csv")) + sorted(root.glob("data/online/*.csv"))
    with connect() as conn, conn.cursor() as cur:
        cur.execute("create schema if not exists raw")
        for table, cols in TABLES.values():
            defs = ", ".join(f"{c} text" for c in cols)
            cur.execute(
                f"create table if not exists {table} ({defs}, "
                "_source_file text, _loaded_at timestamptz default now())"
            )
        for f in files:
            with open(f, newline="") as fh:
                reader = csv.DictReader(fh)
                key = reader.fieldnames[0]
                table, cols = TABLES[key]
                rows = [[r[c] for c in cols] + [f.name] for r in reader]
            cur.executemany(
                f"insert into {table} ({', '.join(cols)}, _source_file) values ({', '.join(['%s'] * (len(cols) + 1))})",
                rows,
            )
            print(f"loaded {len(rows):>4} rows from {f.name} into {table}")


if __name__ == "__main__":
    main(sys.argv[1:])
