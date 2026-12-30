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
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, ArrayType

meteo_schema = StructType([
    StructField("hourly", StructType([
        StructField("time", ArrayType(StringType()), True),
        StructField("temperature_2m", ArrayType(DoubleType()), True),
        StructField("shortwave_radiation", ArrayType(DoubleType()), True),
        StructField("direct_radiation", ArrayType(DoubleType()), True),
        StructField("diffuse_radiation", ArrayType(DoubleType()), True),
        StructField("cloud_cover", ArrayType(DoubleType()), True),
    ]), True)
])

raw_meteo = (
    spark.table("lh_voltflow_bronze.bronze_open_meteo")
    .withColumn("j", F.from_json("raw_payload", meteo_schema))
    .withColumn(
        "zipped",
        F.arrays_zip(
            "j.hourly.time",
            "j.hourly.temperature_2m",
            "j.hourly.shortwave_radiation",
            "j.hourly.direct_radiation",
            "j.hourly.diffuse_radiation",
            "j.hourly.cloud_cover",
        ),
    )
    .withColumn("rec", F.explode("zipped"))
    .select(
        F.col("city"),
        F.to_timestamp(F.col("rec.time")).alias("hour_utc"),
        F.col("api_type"),
        F.col("rec.temperature_2m").alias("temperature_c"),
        F.col("rec.shortwave_radiation").alias("shortwave_radiation_wm2"),
        F.col("rec.direct_radiation").alias("direct_radiation_wm2"),
        F.col("rec.diffuse_radiation").alias("diffuse_radiation_wm2"),
        F.col("rec.cloud_cover").alias("cloud_cover_pct"),
        F.col("ingested_at_utc"),
    )
    .filter(F.col("hour_utc").isNotNull())
    .withColumn("source_priority", F.when(F.col("api_type") == "archive", F.lit(1)).otherwise(F.lit(2)))
)

w_meteo = Window.partitionBy("city", "hour_utc").orderBy(
    F.col("source_priority").asc(),
    F.col("ingested_at_utc").desc(),
)
silver_weather = (
    raw_meteo
    .withColumn("rn", F.row_number().over(w_meteo))
    .filter(F.col("rn") == 1)
    .drop("rn", "source_priority")
)

target_weather = "silver.weather_hourly"
if not spark.catalog.tableExists(target_weather):
    (
        silver_weather.write.format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .saveAsTable(target_weather)
    )
else:
    (
        DeltaTable.forName(spark, target_weather).alias("t")
        .merge(silver_weather.alias("s"), "t.city = s.city AND t.hour_utc = s.hour_utc")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

nbp_schema = StructType([
    StructField("no", StringType(), True),
    StructField("effectiveDate", StringType(), True),
    StructField("mid", DoubleType(), True),
])

raw_nbp = (
    spark.table("lh_voltflow_bronze.bronze_nbp_eur")
    .withColumn("j", F.from_json("raw_payload", nbp_schema))
    .select(
        F.to_date(F.coalesce(F.col("j.effectiveDate"), F.col("effective_date"))).alias("rate_date"),
        F.col("j.no").alias("nbp_table_no"),
        F.col("j.mid").cast("double").alias("eur_pln_raw"),
        F.col("ingested_at_utc"),
    )
    .filter(F.col("rate_date").isNotNull())
)

w_nbp = Window.partitionBy("rate_date").orderBy(F.col("ingested_at_utc").desc())
dedup_nbp = (
    raw_nbp
    .withColumn("rn", F.row_number().over(w_nbp))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

bounds = dedup_nbp.agg(
    F.min("rate_date").alias("min_dt"),
    F.date_add(F.max("rate_date"), 2).alias("max_dt"),
).first()

calendar_df = spark.sql(
    f"SELECT explode(sequence(DATE '{bounds['min_dt']}', DATE '{bounds['max_dt']}', INTERVAL 1 DAY)) AS rate_date"
)

w_ffill = Window.orderBy("rate_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
silver_nbp = (
    calendar_df
    .join(dedup_nbp, on="rate_date", how="left")
    .withColumn("eur_pln_rate", F.last("eur_pln_raw", ignorenulls=True).over(w_ffill))
    .withColumn("source_rate_date", F.last(F.when(F.col("eur_pln_raw").isNotNull(), F.col("rate_date")), ignorenulls=True).over(w_ffill))
    .withColumn("is_forward_filled", F.col("eur_pln_raw").isNull())
    .filter(F.col("eur_pln_rate").isNotNull())
    .select("rate_date", "eur_pln_rate", "source_rate_date", "is_forward_filled", "nbp_table_no")
)

target_nbp = "silver.nbp_eur_daily"
if not spark.catalog.tableExists(target_nbp):
    (
        silver_nbp.write.format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .saveAsTable(target_nbp)
    )
else:
    (
        DeltaTable.forName(spark, target_nbp).alias("t")
        .merge(silver_nbp.alias("s"), "t.rate_date = s.rate_date")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

print(f"silver.weather_hourly rows: {spark.table(target_weather).count()}")
print(f"silver.nbp_eur_daily rows: {spark.table(target_nbp).count()}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
