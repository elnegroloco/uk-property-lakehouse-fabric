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

data_month = "2026-10"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

columns = ["transaction_id","price","date_of_transfer","postcode","property_type",
           "old_new","duration","paon","saon","street","locality","town_city",
           "district","county","ppd_category_type","record_status"]
schema = StructType([StructField(c, StringType(), True) for c in columns])

df = (spark.read.format("csv").option("header", "false").schema(schema)
      .load(f"Files/landing/ppd/monthly/pp-monthly-{data_month}.csv")
      .withColumn("_source_file", F.col("_metadata.file_name"))
      .withColumn("_ingested_at", F.current_timestamp()))

df.write.format("delta").mode("append").saveAsTable("ppd.brz_ppd_monthly_changes")

df.groupBy("record_status").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
