"""Load one batch of gold data into PostgreSQL. Safe to rerun."""
import argparse
import io
import os

import pandas as pd
import psycopg

TABLES = """
CREATE TABLE IF NOT EXISTS tower_health (
    batch_date date, tower_id text, province text, city text, suburb text,
    sessions bigint, drop_rate double precision, avg_signal_dbm double precision,
    linked_complaints bigint, is_anomaly boolean, processed_at timestamptz,
    PRIMARY KEY (batch_date, tower_id));
CREATE TABLE IF NOT EXISTS complaints (
    batch_date date, complaint_id text, subscriber_id text, created_at timestamp,
    complaint_text text, category text, sentiment text, urgency text,
    category_score double precision, model_name text, tagged_at timestamptz,
    PRIMARY KEY (batch_date, complaint_id));
"""


def replace_batch(cur, table, df, batch_date):
    """Delete this batch, then insert it again."""
    cur.execute(f"DELETE FROM {table} WHERE batch_date = %s", (batch_date,))
    columns = ", ".join(df.columns)
    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=False)
    with cur.copy(f"COPY {table} ({columns}) FROM STDIN WITH (FORMAT csv)") as copy:
        copy.write(buffer.getvalue())
    print(f"{table}: loaded {len(df):,} rows")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-date", required=True)
    batch_date = parser.parse_args().batch_date
    batch = f"batch_date={batch_date}"

    towers = pd.read_parquet(f"data/silver/towers/{batch}")[
        ["tower_id", "province", "city", "suburb"]]
    health = pd.read_parquet(f"data/gold/tower_health/{batch}").merge(
        towers, on="tower_id", how="left", validate="one_to_one")
    health = health[["tower_id", "province", "city", "suburb", "sessions",
                     "drop_rate", "avg_signal_dbm", "linked_complaints",
                     "is_anomaly", "processed_at"]]
    complaints = pd.read_parquet(f"data/gold/complaints_tagged/{batch}")[
        ["complaint_id", "subscriber_id", "created_at", "complaint_text",
         "category", "sentiment", "urgency", "category_score",
         "model_name", "tagged_at"]]

    # One transaction: both tables update, or neither does
    with psycopg.connect(os.environ["WAREHOUSE_URL"]) as conn:
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute(TABLES)
            for table, df in [("tower_health", health), ("complaints", complaints)]:
                replace_batch(cur, table, df.assign(batch_date=batch_date), batch_date)


if __name__ == "__main__":
    main()