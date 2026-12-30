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

from pyspark.sql.types import StructType, StructField, StringType, TimestampType, LongType

spark.sql("""
CREATE TABLE IF NOT EXISTS meta_watermark (
    source_name STRING,
    last_loaded_date STRING,
    last_run_at_utc TIMESTAMP,
    rows_ingested LONG,
    batch_id STRING
) USING DELTA
""")

print("meta_watermark ready.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
