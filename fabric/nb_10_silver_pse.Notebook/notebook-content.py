# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "a1fcc34f-32de-4249-8e9d-d30f179555a4",
# META       "default_lakehouse_name": "lh_voltflow_silver",
# META       "default_lakehouse_workspace_id": "b6916507-238a-4726-9668-dc85eb5b94d9",
# META       "known_lakehouses": [
# META         {
# META           "id": "a1fcc34f-32de-4249-8e9d-d30f179555a4"
# META         },
# META         {
# META           "id": "9c37e985-925f-4f3a-9dd6-43df6be1dc69"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

rce_schema = StructType([
    StructField("dtime_utc", StringType(), True),
    StructField("dtime", StringType(), True),
    StructField("period", StringType(), True),
    StructField("rce_pln", DoubleType(), True),
    StructField("business_date", StringType(), True),
])

raw_rce = (
    spark.table("lh_voltflow_bronze.bronze_pse_rce")
    .withColumn("j", F.from_json("raw_payload", rce_schema))
    .select(
        F.to_timestamp(F.col("j.dtime_utc")).alias("slot_end_utc"),
        F.col("j.dtime").alias("slot_end_local_str"),
        F.col("j.period").alias("period_label"),
        F.to_date(F.coalesce(F.col("j.business_date"), F.col("business_date"))).alias("business_date"),
        F.col("j.rce_pln").cast("double").alias("rce_pln_mwh"),
        F.col("ingested_at_utc"),
        F.col("batch_id"),
    )
    .filter(F.col("slot_end_utc").isNotNull())
)

w_rce = Window.partitionBy("slot_end_utc").orderBy(F.col("ingested_at_utc").desc())
dedup_rce = (
    raw_rce
    .withColumn("rn", F.row_number().over(w_rce))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

w_day = Window.partitionBy("business_date")
silver_rce = (
    dedup_rce
    .withColumn("slot_start_utc", F.expr("slot_end_utc - INTERVAL 15 MINUTES"))
    .withColumn("slot_start_warsaw", F.from_utc_timestamp("slot_start_utc", "Europe/Warsaw"))
    .withColumn("rce_pln_kwh", F.round(F.col("rce_pln_mwh") / F.lit(1000.0), 6))
    .withColumn("is_negative_price", F.col("rce_pln_mwh") < F.lit(0.0))
    .withColumn("slots_in_day", F.count("*").over(w_day))
    .withColumn("is_dst_transition_day", F.col("slots_in_day") != F.lit(96))
)

target_rce = "silver.pse_rce_15min"
if not spark.catalog.tableExists(target_rce):
    (
        silver_rce.write.format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .saveAsTable(target_rce)
    )
else:
    (
        DeltaTable.forName(spark, target_rce).alias("t")
        .merge(silver_rce.alias("s"), "t.slot_end_utc = s.slot_end_utc")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

pdgsz_schema = StructType([
    StructField("dtime_utc", StringType(), True),
    StructField("dtime", StringType(), True),
    StructField("usage_fcst", IntegerType(), True),
    StructField("business_date", StringType(), True),
])

raw_pdgsz = (
    spark.table("lh_voltflow_bronze.bronze_pse_pdgsz")
    .withColumn("j", F.from_json("raw_payload", pdgsz_schema))
    .select(
        F.to_timestamp(F.col("j.dtime_utc")).alias("hour_utc"),
        F.to_date(F.coalesce(F.col("j.business_date"), F.col("business_date"))).alias("business_date"),
        F.col("j.usage_fcst").cast("int").alias("usage_fcst_code"),
        F.col("ingested_at_utc"),
        F.col("batch_id"),
    )
    .filter(F.col("hour_utc").isNotNull())
)

w_pdgsz = Window.partitionBy("hour_utc").orderBy(F.col("ingested_at_utc").desc())
silver_pdgsz = (
    raw_pdgsz
    .withColumn("rn", F.row_number().over(w_pdgsz))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn(
        "grid_status",
        F.when(F.col("usage_fcst_code") == 0, "RECOMMENDED_USE")
         .when(F.col("usage_fcst_code") == 1, "NORMAL")
         .when(F.col("usage_fcst_code") == 2, "SAVING_RECOMMENDED")
         .when(F.col("usage_fcst_code") == 3, "SAVING_REQUIRED")
         .otherwise("UNKNOWN")
    )
)

target_pdgsz = "silver.pse_grid_status"
if not spark.catalog.tableExists(target_pdgsz):
    (
        silver_pdgsz.write.format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .saveAsTable(target_pdgsz)
    )
else:
    (
        DeltaTable.forName(spark, target_pdgsz).alias("t")
        .merge(silver_pdgsz.alias("s"), "t.hour_utc = s.hour_utc")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

print(f"silver.pse_rce_15min rows: {spark.table(target_rce).count()}")
print(f"silver.pse_grid_status rows: {spark.table(target_pdgsz).count()}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
