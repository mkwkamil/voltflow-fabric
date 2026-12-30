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
p_lookback_days = 2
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

END_DATE = TODAY + timedelta(days=1)

def get_start_date(source_name: str) -> date:
    if p_mode == "backfill":
        return TODAY - timedelta(days=int(p_backfill_days))
    row = (
        spark.table("meta_watermark")
        .filter(F.col("source_name") == source_name)
        .orderBy(F.col("last_run_at_utc").desc())
        .first()
    )
    if row and row["last_loaded_date"]:
        last_dt = date.fromisoformat(row["last_loaded_date"])
        # Bufor zakładkowy (overlap) chroni przed przegapieniem rewizji
        return last_dt - timedelta(days=int(p_lookback_days))
    return TODAY - timedelta(days=7)

def fetch_pse_odata(endpoint: str, start_dt: date, end_dt: date) -> list[dict]:
    base_url = f"https://api.raporty.pse.pl/api/{endpoint}"
    flt = f"business_date ge '{start_dt.isoformat()}' and business_date le '{end_dt.isoformat()}'"
    url = f"{base_url}?$filter={flt}&$first=1000"
    rows = []
    while url:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        payload = resp.json()
        rows.extend(payload.get("value", []))
        url = payload.get("nextLink")
    return rows

def ingest_pse_endpoint(endpoint: str, table_name: str) -> int:
    start_dt = get_start_date(table_name)
    raw_rows = fetch_pse_odata(endpoint, start_dt, END_DATE)
    if not raw_rows:
        print(f"{table_name}: 0 rows for {start_dt}..{END_DATE}")
        return 0

    now_utc = datetime.now(timezone.utc)

    records = [
        (
            r.get("business_date"),
            json.dumps(r, ensure_ascii=False),
            endpoint,
            p_batch_id,
            now_utc.isoformat(),
        )
        for r in raw_rows
    ]
    schema = StructType([
        StructField("business_date", StringType(), True),
        StructField("raw_payload", StringType(), False),
        StructField("source_endpoint", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("ingested_at_utc", StringType(), False),
    ])

    df = spark.createDataFrame(records, schema=schema).withColumn(
        "ingested_at_utc", F.to_timestamp("ingested_at_utc")
    )
    df.write.format("delta").mode("append").saveAsTable(table_name)

    max_bdate = max((r.get("business_date") for r in raw_rows if r.get("business_date")), default=TODAY.isoformat())
    spark.createDataFrame(
        [(table_name, max_bdate, now_utc, len(raw_rows), p_batch_id)],
        ["source_name", "last_loaded_date", "last_run_at_utc", "rows_ingested", "batch_id"],
    ).write.format("delta").mode("append").saveAsTable("meta_watermark")

    print(f"{table_name}: appended {len(raw_rows)} rows ({start_dt}..{END_DATE}, max={max_bdate})")
    return len(raw_rows)

rce_cnt = ingest_pse_endpoint("rce-pln", "bronze_pse_rce")
pdgsz_cnt = ingest_pse_endpoint("pdgsz", "bronze_pse_pdgsz")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(json.dumps({"rce_rows": rce_cnt, "pdgsz_rows": pdgsz_cnt}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
