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

# PARAMETERS CELL ********************

#PARAMETER CELL - which month to load (the pipeline overwrites this)
data_month = "2026-10"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# read this month's file, tag it, and write it to Bronze (safe to rerun)
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

columns = ["transaction_id", "price", "date_of_transfer", "postcode", "property_type",
           "old_new", "duration", "paon", "saon", "street", "locality", "town_city",
           "district", "county", "ppd_category_type", "record_status"]
schema = StructType([StructField(c, StringType(), True) for c in columns])

file_name = f"pp-monthly-{data_month}.csv"

df = (spark.read.format("csv").option("header", "false").schema(schema)
      .load(f"Files/landing/ppd/monthly/{file_name}")
      .withColumn("_source_file", F.col("_metadata.file_name"))
      .withColumn("_ingested_at", F.current_timestamp()))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# GUARD - stop if the file is empty
row_count = df.count()

if row_count == 0:
    raise Exception(f"Monthly file {file_name} is empty")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# GUARD - stop if this file contains nothing new (Land Registry may not have published yet)
previous_batches = (spark.table("ppd.brz_ppd_monthly_changes")
                    .filter(F.col("_source_file") != file_name)
                    .select("transaction_id", "record_status"))

new_rows = df.select("transaction_id", "record_status")

unseen_rows = new_rows.join(previous_batches, on=["transaction_id", "record_status"], how="left_anti").count()

if unseen_rows == 0:
    raise Exception(f"{file_name} contains no new records - the source file may not have been updated yet")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# write to Bronze, replacing only this month's rows (idempotent)
(df.write.format("delta")
   .mode("overwrite")
   .option("replaceWhere", f"_source_file = '{file_name}'")
   .saveAsTable("ppd.brz_ppd_monthly_changes"))

df.groupBy("record_status").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
