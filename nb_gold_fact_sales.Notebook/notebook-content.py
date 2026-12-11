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

slv          = spark.table("lh_silver.ppd.slv_ppd_transactions")
dim_property = spark.table("ppd.dim_property")
dim_location = spark.table("ppd.dim_location")

print(f"Silver sales: {slv.count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

sales = slv.withColumn("date_key", F.date_format("transfer_date", "yyyyMMdd").cast("int"))

sales.select("transfer_date", "date_key").show(3)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

props = dim_property.select("property_key", "property_type", "tenure", "is_new_build")

sales = sales.join(props, on=["property_type", "tenure", "is_new_build"], how="left")

print(f"Sales with no property_key: {sales.filter('property_key IS NULL').count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

locs = (dim_location
    .filter("location_key <> -1")
    .select("location_key",
            F.col("postcode").alias("loc_postcode"),
            "valid_from", "valid_to"))

sales = sales.join(locs,
    (sales.postcode == locs.loc_postcode) &
    (sales.transfer_date >= locs.valid_from) &
    (sales.transfer_date <= locs.valid_to),
    how="left")

(sales.filter(F.col("postcode") == "DL6 3BJ")
      .select("postcode", "transfer_date", "location_key")
      .orderBy("transfer_date")
      .show(truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact = sales.select(
    "transaction_id",
    "date_key",
    "property_key",
    F.coalesce("location_key", F.lit(-1).cast("long")).alias("location_key"),
    "price",
    "is_standard_sale",
    "is_price_outlier"
)

fact.show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

(fact.withColumn("_processed_at", F.current_timestamp())
    .write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ppd.fact_sales"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

f = spark.table("ppd.fact_sales")

print(f"Silver: {slv.count()} | Fact: {f.count()}")
print(f"Missing property_key: {f.filter('property_key IS NULL').count()}")
print(f"Unknown location (-1): {f.filter('location_key = -1').count()}")

dim_date = spark.table("ppd.dim_date")
print(f"Sales with no matching date: {f.join(dim_date, 'date_key', 'left_anti').count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
