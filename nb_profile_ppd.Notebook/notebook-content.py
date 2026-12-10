# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "c01721ca-afdc-465a-af34-7430b156979f",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "fb61fb69-5b62-4652-9035-b3e7396e762b",
# META       "known_lakehouses": [
# META         {
# META           "id": "c01721ca-afdc-465a-af34-7430b156979f"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
df = spark.table("ppd.brz_ppd_transactions")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 1. Code values: do they match the official guide?
for c in ["property_type", "old_new", "duration", "ppd_category_type", "record_status"]:
    df.groupBy(c).count().orderBy(F.desc("count")).show()



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 2. Nulls or blanks per column
df.select([
    F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).alias(c)
    for c in df.columns
]).show(vertical=True)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 3. Price and date ranges
df.select(
    F.min(F.col("price").cast("long")).alias("min_price"),
    F.max(F.col("price").cast("long")).alias("max_price"),
    F.min("date_of_transfer").alias("first_date"),
    F.max("date_of_transfer").alias("last_date")
).show()

# 4. Duplicate transaction IDs
print(df.groupBy("transaction_id").count().filter("count > 1").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
