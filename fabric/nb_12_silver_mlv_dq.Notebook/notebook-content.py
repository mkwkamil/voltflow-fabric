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
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS silver.mlv_market_15min_clean (
# MAGIC     CONSTRAINT valid_rce_not_null CHECK (rce_pln_mwh IS NOT NULL) ON MISMATCH DROP,
# MAGIC     CONSTRAINT valid_rce_range CHECK (rce_pln_mwh BETWEEN -5000 AND 20000) ON MISMATCH DROP,
# MAGIC     CONSTRAINT valid_eur_rate CHECK (eur_pln_rate > 0 AND eur_pln_rate < 10) ON MISMATCH DROP
# MAGIC )
# MAGIC AS
# MAGIC SELECT
# MAGIC     r.slot_start_utc,
# MAGIC     r.slot_end_utc,
# MAGIC     r.slot_start_warsaw,
# MAGIC     r.business_date,
# MAGIC     r.rce_pln_mwh,
# MAGIC     r.rce_pln_kwh,
# MAGIC     r.is_negative_price,
# MAGIC     r.slots_in_day,
# MAGIC     r.is_dst_transition_day,
# MAGIC     COALESCE(g.grid_status, 'UNKNOWN') AS grid_status,
# MAGIC     n.eur_pln_rate,
# MAGIC     n.is_forward_filled AS eur_is_forward_filled,
# MAGIC     ROUND(r.rce_pln_kwh / n.eur_pln_rate, 6) AS rce_eur_kwh
# MAGIC FROM silver.pse_rce_15min r
# MAGIC LEFT JOIN silver.pse_grid_status g
# MAGIC     ON date_trunc('hour', r.slot_start_utc) = g.hour_utc
# MAGIC LEFT JOIN silver.nbp_eur_daily n
# MAGIC     ON r.business_date = n.rate_date;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC REFRESH MATERIALIZED LAKE VIEW silver.mlv_market_15min_clean;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
