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
# META         },
# META         {
# META           "id": "bffb06dc-02f3-42d2-84d8-554d9bf3e753"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window


slv = (spark.table("lh_silver.ppd.slv_ppd_transactions")
       .filter("is_valid_postcode = true"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

versions = (slv
    .groupBy("postcode", "town_city", "district", "county")
    .agg(F.min("transfer_date").alias("first_seen"),
         F.max("transfer_date").alias("last_seen")))

print(versions.count())
print(versions.select("postcode").distinct().count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

versions.show(30, truncate = False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

w = Window.partitionBy("postcode").orderBy("last_seen", "first_seen")

versions = (versions
    .withColumn("prev_last_seen", F.lag("last_seen").over(w))
    .withColumn("next_last_seen", F.lead("last_seen").over(w))
    .withColumn("valid_from",
        F.when(F.col("prev_last_seen").isNull(), F.lit("1900-01-01").cast("date"))
         .otherwise(F.date_add("prev_last_seen", 1)))
    .withColumn("valid_to",
        F.when(F.col("next_last_seen").isNull(), F.lit("9999-12-31").cast("date"))
         .otherwise(F.col("last_seen")))
    .withColumn("is_current", F.col("next_last_seen").isNull())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(versions
    .filter(F.col("postcode").isin("DL6 3BJ", "PO8 9TQ", "NN1 5QZ"))
    .select("postcode", "district", "first_seen", "last_seen", "valid_from", "valid_to", "is_current")
    .orderBy("postcode", "valid_from")
    .show(truncate=False))

# Every postcode must have exactly ONE current version
bad = (versions.groupBy("postcode")
       .agg(F.sum(F.col("is_current").cast("int")).alias("n_current"))
       .filter("n_current <> 1"))
print(f"Postcodes without exactly one current version: {bad.count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_location = (versions
    .withColumn("postcode_area", F.regexp_extract("postcode", r"^([A-Z]{1,2})", 1))
    .withColumn("location_key", F.row_number().over(Window.orderBy("postcode", "valid_from")).cast("long"))
    .select("location_key", "postcode", "postcode_area", "town_city", "district",
            "county", "valid_from", "valid_to", "is_current"))
            

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

unknown = (spark.createDataFrame(
        [(-1, "UNKNOWN", "UNKNOWN", "UNKNOWN", "UNKNOWN", "UNKNOWN")],
        ["location_key", "postcode", "postcode_area", "town_city", "district", "county"])
    .withColumn("location_key", F.col("location_key").cast("long"))
    .withColumn("valid_from", F.lit("1900-01-01").cast("date"))
    .withColumn("valid_to",   F.lit("9999-12-31").cast("date"))
    .withColumn("is_current", F.lit(True)))

dim_location = dim_location.unionByName(unknown)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(dim_location
    .withColumn("_processed_at", F.current_timestamp())
    .write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ppd.dim_location"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

loc = spark.table("ppd.dim_location")

print(f"Rows: {loc.count()}")
print(f"Unique keys: {loc.select('location_key').distinct().count()}")
print(f"Current rows: {loc.filter('is_current').count()}")
print(f"Postcodes with history: {loc.groupBy('postcode').count().filter('count > 1').count()}")

loc.filter(F.col("postcode").isin("DL6 3BJ", "UNKNOWN")).orderBy("location_key").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
