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
from pyspark.sql.window import Window

base = (spark.table("ppd.brz_ppd_transactions")
        .drop("_source_file", "_ingested_at")
        .filter(F.col("date_of_transfer").startswith("2024"))
        .orderBy("transaction_id").limit(12)
        .withColumn("n", F.row_number().over(Window.orderBy("transaction_id"))))

n = F.col("n")
batch = (base
    .withColumn("record_status",
        F.when(n <= 5, "C").when(n <= 8, "D").when(n <= 10, "A")
         .when(n == 11, "C").otherwise("D"))
    .withColumn("price",
        F.when(n <= 5, (F.col("price").cast("long") + 10000).cast("string"))
         .when(n == 10, F.lit("-5"))
         .otherwise(F.col("price")))
    .withColumn("transaction_id",
        F.when(n == 9,  F.lit("{TEST-NEW-0001}"))
         .when(n == 10, F.lit("{TEST-BAD-0001}"))
         .when(n == 12, F.lit("{TEST-GHOST-0001}"))
         .otherwise(F.col("transaction_id")))
    .withColumn("date_of_transfer",
        F.when(n.isin(9, 10), F.lit("2026-10-15 00:00"))
         .when(n == 11, F.lit("2018-06-01 00:00"))
         .otherwise(F.col("date_of_transfer"))))

dup = batch.filter(n == 1).withColumn("record_status", F.lit("D"))

batch = (batch.unionByName(dup).drop("n")
         .withColumn("_source_file", F.lit("test-batch-01.csv"))
         .withColumn("_ingested_at", F.current_timestamp()))

batch.write.format("delta").mode("append").saveAsTable("ppd.brz_ppd_monthly_changes")
batch.select("transaction_id", "price", "date_of_transfer", "record_status").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
