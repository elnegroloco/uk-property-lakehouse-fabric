# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "bffb06dc-02f3-42d2-84d8-554d9bf3e753",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "fb61fb69-5b62-4652-9035-b3e7396e762b",
# META       "known_lakehouses": [
# META         {
# META           "id": "bffb06dc-02f3-42d2-84d8-554d9bf3e753"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F

slv = spark.table("ppd.slv_ppd_transactions").filter("is_valid_postcode = true")

# Postcodes that appear under more than one district
moved = (slv.groupBy("postcode")
            .agg(F.countDistinct("district").alias("n_districts"))
            .filter("n_districts > 1"))
print(f"Postcodes with more than one district: {moved.count()}")

# Show 5 examples, with when each district was first and last seen
examples = [r.postcode for r in moved.limit(5).collect()]
(slv.filter(F.col("postcode").isin(examples))
    .groupBy("postcode", "district")
    .agg(F.min("transfer_date").alias("first_seen"),
         F.max("transfer_date").alias("last_seen"))
    .orderBy("postcode", "first_seen")
    .show(truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM lh_silver.ppd.slv_ppd_transactions LIMIT 10")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
