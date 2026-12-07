"""
Day 3 add-on: row vs columnar storage (CSV vs Parquet) + partition pruning.

Setup (Ubuntu, inside your project with .venv active):
    pip install pandas pyarrow duckdb
Run:
    python day3_columnar.py

It creates 1,000,000 fake claims, saves them three ways, and compares
file size and query speed. Output goes to ./columnar_demo/ (git-ignored).
"""

import glob
import os
import shutil
import time

import duckdb
import numpy as np
import pandas as pd

N = 1_000_000
OUT = "columnar_demo"


def folder_mb(path: str) -> float:
    """Size of a file or a whole folder, in MB."""
    if os.path.isfile(path):
        return os.path.getsize(path) / 1_048_576
    total = 0
    for root, _, files in os.walk(path):
        total += sum(os.path.getsize(os.path.join(root, f)) for f in files)
    return total / 1_048_576


def timed(label: str, fn):
    start = time.perf_counter()
    result = fn()
    secs = time.perf_counter() - start
    print(f"  {label:<48} {secs:6.2f} s   result={result:,.0f}")
    return secs


# ---------------------------------------------------------------------
# 1. Generate 1M claims (with a wide text column, like real claim notes)
# ---------------------------------------------------------------------
print(f"Generating {N:,} claims...")
rng = np.random.default_rng(42)
notes = [
    "Rear-end collision at intersection, minor bumper damage, no injuries reported",
    "Water leak from upstairs bathroom damaged kitchen ceiling and cabinets",
    "Claimant reports neck pain after accident, PIP medical bills submitted",
    "Hail damage to roof shingles and gutters, contractor estimate pending",
]
claims = pd.DataFrame({
    "claim_id": np.arange(1, N + 1),
    "policy_number": "P-" + pd.Series(rng.integers(0, 50_000, N)).astype(str),
    "claim_type": rng.choice(["auto", "property", "injury"], N),
    "status": rng.choice(["Filed", "Assessed", "Approved", "Paid"], N),
    "amount": rng.uniform(500, 50_000, N).round(2),
    "loss_date": pd.Timestamp("2026-01-01") + pd.to_timedelta(rng.integers(0, 330, N), unit="D"),
    "adjuster_notes": rng.choice(notes, N),
})
claims["loss_month"] = claims["loss_date"].dt.month

shutil.rmtree(OUT, ignore_errors=True)
os.makedirs(OUT)
csv_path = f"{OUT}/claims.csv"
parquet_path = f"{OUT}/claims.parquet"
part_path = f"{OUT}/claims_partitioned"

# ---------------------------------------------------------------------
# 2. Save the same data three ways
# ---------------------------------------------------------------------
print("Writing CSV, Parquet, and month-partitioned Parquet...")
claims.to_csv(csv_path, index=False)
claims.to_parquet(parquet_path, compression="snappy")
claims.to_parquet(part_path, partition_cols=["loss_month"], compression="snappy")

print("\n=== 1. File size (same 1M rows) ===")
csv_mb = folder_mb(csv_path)
pq_mb = folder_mb(parquet_path)
print(f"  CSV (row-based text)           {csv_mb:8.1f} MB")
print(f"  Parquet (columnar, compressed) {pq_mb:8.1f} MB   -> {csv_mb / pq_mb:.1f}x smaller")
print(f"  Parquet partitioned by month   {folder_mb(part_path):8.1f} MB "
      f"in {len(glob.glob(part_path + '/*'))} folders")

# ---------------------------------------------------------------------
# 3. Column pruning: we only need ONE column (amount)
# ---------------------------------------------------------------------
print("\n=== 2. Sum of claim amounts (needs only the 'amount' column) ===")
t_csv = timed("CSV     -> must parse every row's full text",
              lambda: pd.read_csv(csv_path, usecols=["amount"])["amount"].sum())
t_pq = timed("Parquet -> reads just the 'amount' column",
             lambda: pd.read_parquet(parquet_path, columns=["amount"])["amount"].sum())
print(f"  Parquet was about {t_csv / t_pq:.0f}x faster")

# ---------------------------------------------------------------------
# 4. Partition pruning with DuckDB (an in-process analytics SQL engine)
# ---------------------------------------------------------------------
print("\n=== 3. November claims only (partition pruning) ===")
con = duckdb.connect()
all_files = f"read_parquet('{parquet_path}')"
by_month = f"read_parquet('{part_path}/*/*.parquet', hive_partitioning=true)"

timed("Single Parquet file, filter on loss_month",
      lambda: con.execute(f"SELECT SUM(amount) FROM {all_files} WHERE loss_month = 11").fetchone()[0])
timed("Partitioned: reads only the loss_month=11 folder",
      lambda: con.execute(f"SELECT SUM(amount) FROM {by_month} WHERE loss_month = 11").fetchone()[0])
print("  (On 1M rows both are fast; with billions of rows the skipped "
      "partitions are what save time and money.)")

# ---------------------------------------------------------------------
# 5. Peek inside a Parquet file: it stores its own schema
# ---------------------------------------------------------------------
print("\n=== 4. Parquet carries its own schema (CSV doesn't) ===")
for column_name, column_type, *_ in con.execute(f"DESCRIBE SELECT * FROM {all_files}").fetchall():
    print(f"  {column_name:<16} {column_type}")

print("Done. Files are in ./columnar_demo/ (delete it any time).")