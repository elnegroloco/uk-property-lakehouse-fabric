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

from pyspark.sql import functions as F

dates = spark.sql("""
    SELECT explode(sequence(to_date('2020-01-01'), to_date('2026-12-31'), interval 1 day)) AS date
""")
print(dates.count())
dates.show(3)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


dim_date = (dates
    .withColumn("date_key",  F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date") )
    .withColumn("quarter", F.quarter("date") )
    .withColumn("month",  F.month("date") )
    .withColumn("month_name", F.date_format("date", "MMMM") )
    .withColumn("year_month", F.date_format("date", "yyyy-MM") )
    .withColumn("day_name",   F.date_format("date", "EEEE") )
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7) )
)
dim_date.show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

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

# CELL ********************

d = spark.table("ppd.dim_date")
print(d.count())                          # expect 2557
d.filter("date = '2024-01-15'").show()   # should say Monday, not a weekend
d.groupBy("is_weekend").count().show()   # roughly 2 in 7 days are weekends

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
