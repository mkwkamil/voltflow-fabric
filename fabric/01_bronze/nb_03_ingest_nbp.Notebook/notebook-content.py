# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "9c37e985-925f-4f3a-9dd6-43df6be1dc69",
# META       "default_lakehouse_name": "lh_voltflow_bronze",
# META       "default_lakehouse_workspace_id": "b6916507-238a-4726-9668-dc85eb5b94d9",
# META       "known_lakehouses": [
# META         {
# META           "id": "9c37e985-925f-4f3a-9dd6-43df6be1dc69"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

p_mode = "backfill"
p_backfill_days = 180
p_lookback_days = 5
p_batch_id = "manual-init"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from datetime import date, datetime, timedelta, timezone
import requests
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

TODAY = date.today()
TABLE_NAME = "bronze_nbp_eur"

def get_start_date() -> date:
    if p_mode == "backfill":
        return TODAY - timedelta(days=int(p_backfill_days))
    row = (
        spark.table("meta_watermark")
        .filter(F.col("source_name") == TABLE_NAME)
        .orderBy(F.col("last_run_at_utc").desc())
        .first()
    )
    if row and row["last_loaded_date"]:
        return date.fromisoformat(row["last_loaded_date"]) - timedelta(days=int(p_lookback_days))
    return TODAY - timedelta(days=14)

start_dt = get_start_date()
now_utc = datetime.now(timezone.utc)
all_rates = []

cursor = start_dt
while cursor <= TODAY:
    chunk_end = min(cursor + timedelta(days=85), TODAY)
    url = f"https://api.nbp.pl/api/exchangerates/rates/a/eur/{cursor.isoformat()}/{chunk_end.isoformat()}/?format=json"
    resp = requests.get(url, timeout=30)
    if resp.status_code == 404:
        print(f"NBP 404 (no trading days) for {cursor}..{chunk_end}")
    else:
        resp.raise_for_status()
        data = resp.json()
        for rate in data.get("rates", []):
            all_rates.append((
                rate.get("effectiveDate"),
                json.dumps(rate, ensure_ascii=False),
                url,
                p_batch_id,
                now_utc.isoformat(),
            ))
    cursor = chunk_end + timedelta(days=1)

if all_rates:
    schema = StructType([
        StructField("effective_date", StringType(), True),
        StructField("raw_payload", StringType(), False),
        StructField("source_endpoint", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("ingested_at_utc", StringType(), False),
    ])
    df = spark.createDataFrame(all_rates, schema=schema).withColumn(
        "ingested_at_utc", F.to_timestamp("ingested_at_utc")
    )
    df.write.format("delta").mode("append").saveAsTable(TABLE_NAME)

    max_dt = max(r[0] for r in all_rates if r[0])
    spark.createDataFrame(
        [(TABLE_NAME, max_dt, now_utc, len(all_rates), p_batch_id)],
        ["source_name", "last_loaded_date", "last_run_at_utc", "rows_ingested", "batch_id"],
    ).write.format("delta").mode("append").saveAsTable("meta_watermark")
    print(f"{TABLE_NAME}: appended {len(all_rates)} rows (max={max_dt})")
else:
    print(f"{TABLE_NAME}: 0 new rows.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(json.dumps({"nbp_rows": len(all_rates)}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
