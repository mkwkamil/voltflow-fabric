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

CITIES = [
    {"city": "Krakow", "lat": 50.0647, "lon": 19.9450},
    {"city": "Warszawa", "lat": 52.2297, "lon": 21.0122},
    {"city": "Gdansk", "lat": 54.3520, "lon": 18.6466},
]

TODAY = date.today()
TABLE_NAME = "bronze_open_meteo"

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
    return TODAY - timedelta(days=7)

start_dt = get_start_date()
archive_end = TODAY - timedelta(days=3)
now_utc = datetime.now(timezone.utc)
records = []

for c in CITIES:
    if start_dt <= archive_end:
        url = (
            f"https://archive-api.open-meteo.com/v1/archive"
            f"?latitude={c['lat']}&longitude={c['lon']}"
            f"&start_date={start_dt.isoformat()}&end_date={archive_end.isoformat()}"
            f"&hourly=temperature_2m,shortwave_radiation,direct_radiation,diffuse_radiation,cloud_cover"
            f"&timezone=UTC"
        )
        r = requests.get(url, timeout=30)
        r.raise_for_status()
        records.append((c["city"], "archive", start_dt.isoformat(), archive_end.isoformat(), r.text, p_batch_id, now_utc.isoformat()))

    f_url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={c['lat']}&longitude={c['lon']}"
        f"&past_days=3&forecast_days=2"
        f"&hourly=temperature_2m,shortwave_radiation,direct_radiation,diffuse_radiation,cloud_cover"
        f"&timezone=UTC"
    )
    fr = requests.get(f_url, timeout=30)
    fr.raise_for_status()
    records.append((c["city"], "forecast", (TODAY - timedelta(days=3)).isoformat(), (TODAY + timedelta(days=1)).isoformat(), fr.text, p_batch_id, now_utc.isoformat()))

schema = StructType([
    StructField("city", StringType(), False),
    StructField("api_type", StringType(), False),
    StructField("request_start_date", StringType(), False),
    StructField("request_end_date", StringType(), False),
    StructField("raw_payload", StringType(), False),
    StructField("batch_id", StringType(), False),
    StructField("ingested_at_utc", StringType(), False),
])

df = spark.createDataFrame(records, schema=schema).withColumn(
    "ingested_at_utc", F.to_timestamp("ingested_at_utc")
)
df.write.format("delta").mode("append").saveAsTable(TABLE_NAME)

spark.createDataFrame(
    [(TABLE_NAME, TODAY.isoformat(), now_utc, len(records), p_batch_id)],
    ["source_name", "last_loaded_date", "last_run_at_utc", "rows_ingested", "batch_id"],
).write.format("delta").mode("append").saveAsTable("meta_watermark")

print(f"{TABLE_NAME}: appended {len(records)} raw API payloads.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(json.dumps({"open_meteo_payloads": len(records)}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
