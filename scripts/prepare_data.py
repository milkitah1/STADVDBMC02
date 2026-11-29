"""Sample the NYC yellow-taxi parquet files (ALL 12 months) and emit one seed SQL per node.

Table columns kept: pickup_datetime, pu_location_id, trip_distance, fare_amount, payment_type.
Fragmentation (done here at DDB level, mirrored in app/core.js at app level):
    Node 2 <- pickup month 1-6     Node 3 <- pickup month 7-12     Node 1 <- everything
Usage: python scripts/prepare_data.py [--per-month 5000]
"""
import argparse, glob, os, re
import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument("--per-month", type=int, default=5000)
ap.add_argument("--src", default="Parquet")
ap.add_argument("--out", default="db/seed")
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)

COLS = ["tpep_pickup_datetime", "PULocationID", "trip_distance", "fare_amount", "payment_type"]
parts = []
for f in sorted(glob.glob(os.path.join(a.src, "yellow_tripdata_2025-*.parquet"))):
    month = int(re.search(r"2025-(\d\d)", f).group(1))
    df = pd.read_parquet(f, columns=COLS).dropna()
    df = df[(df.tpep_pickup_datetime.dt.year == 2025) & (df.tpep_pickup_datetime.dt.month == month)
            & (df.trip_distance > 0) & (df.fare_amount > 0)]   # drop mis-dated / junk rows
    df = df.sample(n=min(a.per_month, len(df)), random_state=42).sort_values("tpep_pickup_datetime")
    print(f"month {month:02d}: kept {len(df)} sampled rows")
    parts.append(df)

df = pd.concat(parts, ignore_index=True)
df.insert(0, "trip_id", range(1, len(df) + 1))
df["month"] = df.tpep_pickup_datetime.dt.month

def write(name, sub):
    path = os.path.join(a.out, name)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("SET autocommit=0;\n")
        rows = list(sub.itertuples(index=False))
        for i in range(0, len(rows), 500):
            vals = ",".join(
                f"({r.trip_id},'{r.tpep_pickup_datetime:%Y-%m-%d %H:%M:%S}',{r.PULocationID},"
                f"{r.trip_distance:.2f},{r.fare_amount:.2f},{int(r.payment_type)},1,1,0,'2000-01-01 00:00:00.000')"
                for r in rows[i:i + 500])
            fh.write("INSERT INTO trips (trip_id,pickup_datetime,pu_location_id,trip_distance,fare_amount,"
                     f"payment_type,version,origin_node,is_deleted,updated_at) VALUES {vals};\n")
        fh.write("COMMIT;\n")
    print(f"{path}: {len(sub)} rows")

write("node1.sql", df)
write("node2.sql", df[df.month <= 6])
write("node3.sql", df[df.month >= 7])
