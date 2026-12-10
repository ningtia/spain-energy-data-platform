# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: Bronze → clean, typed, deduplicated tables
# MAGIC
# MAGIC The transformation logic lives in `src/energy_platform/silver.py` (unit-tested locally).
# MAGIC This notebook only: reads Bronze → calls those functions → runs data quality checks →
# MAGIC writes Silver. If any check fails, nothing is written.
# MAGIC
# MAGIC | Table | Grain |
# MAGIC |---|---|
# MAGIC | `silver.prices_hourly` | price_type × hour (UTC + local Madrid time) |
# MAGIC | `silver.demand_daily` | day |
# MAGIC | `silver.generation_daily` | day × technology |
# MAGIC | `silver.weather_station_daily` | station × day |
# MAGIC | `silver.weather_national_daily` | day (population-weighted temperature, HDD/CDD) |

# COMMAND ----------

import os
import sys

# Make the repo's Python package importable (this notebook lives in <repo>/databricks/notebooks)
REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "src"))

from energy_platform import silver

dbutils.widgets.text("catalog", "energy")
CATALOG = dbutils.widgets.get("catalog")

# All timestamps are handled in UTC; local Madrid time is derived explicitly.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md ## 1 · Transform

# COMMAND ----------

ree = silver.parse_ree(spark.table(f"{CATALOG}.bronze.ree_raw")).cache()
stations = silver.parse_aemet(spark.table(f"{CATALOG}.bronze.aemet_raw")).cache()

tables = {
    "prices_hourly": silver.prices_hourly(ree),
    "demand_daily": silver.demand_daily(ree),
    "generation_daily": silver.generation_daily(ree),
    "weather_station_daily": stations,
    "weather_national_daily": silver.weather_national_daily(spark, stations),
}

# COMMAND ----------

# MAGIC %md ## 2 · Data quality checks (fail before writing)

# COMMAND ----------

keys = {
    "prices_hourly": ["price_type", "hour_utc"],
    "demand_daily": ["date_local"],
    "generation_daily": ["date_local", "technology"],
    "weather_station_daily": ["station_id", "date_local"],
    "weather_national_daily": ["date_local"],
}
for name, df in tables.items():
    silver.check_unique(df, keys[name], name)
silver.check_hours_per_day(tables["prices_hourly"], "prices_hourly")
print("All data quality checks passed.")

# COMMAND ----------

# MAGIC %md ## 3 · Write (full refresh)

# COMMAND ----------

for name, df in tables.items():
    target = f"{CATALOG}.silver.{name}"
    (df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target))
    print(f"{target}: {spark.table(target).count():,} rows")

# COMMAND ----------

# MAGIC %md ## 4 · Quick look

# COMMAND ----------

display(
    spark.sql(f"""
    SELECT price_type, COUNT(*) AS hours, MIN(date_local) AS first_day, MAX(date_local) AS last_day,
           ROUND(MIN(price_eur_mwh), 2) AS min_price, ROUND(MAX(price_eur_mwh), 2) AS max_price
    FROM {CATALOG}.silver.prices_hourly GROUP BY price_type
""")
)

# COMMAND ----------

# Hottest and coldest days in the national temperature series (sanity check: real events?)
display(
    spark.sql(f"""
    (SELECT 'hottest' AS kind, * FROM {CATALOG}.silver.weather_national_daily
     ORDER BY temp_c DESC LIMIT 3)
    UNION ALL
    (SELECT 'coldest' AS kind, * FROM {CATALOG}.silver.weather_national_daily
     ORDER BY temp_c ASC LIMIT 3)
""")
)
