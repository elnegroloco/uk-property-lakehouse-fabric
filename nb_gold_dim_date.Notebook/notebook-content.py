# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "27a5d43a-3e24-4e51-8366-982dd1621770",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "fb61fb69-5b62-4652-9035-b3e7396e762b",
# META       "known_lakehouses": [
# META         {
# META           "id": "27a5d43a-3e24-4e51-8366-982dd1621770"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# settings - the date range the calendar covers
from pyspark.sql import functions as F
from datetime import date

start_date = "2020-01-01"
end_date = "2030-12-31"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# one row per day, with calendar attributes
dates = spark.sql(f"""
    SELECT explode(sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)) AS date
""")

dim_date = (dates
    .withColumn("date_key",   F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year",       F.year("date"))
    .withColumn("quarter",    F.quarter("date"))
    .withColumn("month",      F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("year_month", F.date_format("date", "yyyy-MM"))
    .withColumn("day_name",   F.date_format("date", "EEEE"))
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))   # 1 = Sunday, 7 = Saturday
    .select("date_key", "date", "year", "quarter", "month",
            "month_name", "year_month", "day_name", "is_weekend")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#  GUARD - every day in the range must be present exactly once
expected_days = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1

actual_days = dim_date.count()
unique_keys = dim_date.select("date_key").distinct().count()

if actual_days != expected_days:
    raise Exception(f"dim_date has {actual_days} days, expected {expected_days}")

if unique_keys != actual_days:
    raise Exception(f"dim_date has duplicate date_keys: {actual_days} rows, {unique_keys} unique keys")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#  save
spark.sql("CREATE SCHEMA IF NOT EXISTS ppd")

(dim_date
    .withColumn("_processed_at", F.current_timestamp())
    .write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ppd.dim_date"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
