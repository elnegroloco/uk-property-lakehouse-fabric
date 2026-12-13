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

# load Silver and the dimensions
from pyspark.sql import functions as F

slv          = spark.table("lh_silver.ppd.slv_ppd_transactions")
dim_property = spark.table("ppd.dim_property")
dim_location = spark.table("ppd.dim_location")
dim_date     = spark.table("ppd.dim_date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# date key (the date written as a number)
sales = slv.withColumn("date_key", F.date_format("transfer_date", "yyyyMMdd").cast("int"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# property key - match on type, tenure and new build
props = dim_property.select("property_key", "property_type", "tenure", "is_new_build")

sales = sales.join(props, on=["property_type", "tenure", "is_new_build"], how="left")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# location key - point-in-time join (postcode + sale date within valid range)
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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# final columns, -1 for unknown locations, keep in memory for the checks
fact = sales.select(
    "transaction_id",
    "date_key",
    "property_key",
    F.coalesce("location_key", F.lit(-1).cast("long")).alias("location_key"),
    "price",
    "is_standard_sale",
    "is_price_outlier"
)

fact = fact.cache()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# GUARDS - check before saving
silver_rows = slv.count()
fact_rows = fact.count()
missing_property = fact.filter("property_key IS NULL").count()
missing_date = fact.join(dim_date, "date_key", "left_anti").count()

if fact_rows != silver_rows:
    raise Exception(f"Row count mismatch: Silver {silver_rows} vs fact {fact_rows}")

if missing_property > 0:
    raise Exception(f"{missing_property} sales have no property_key")

if missing_date > 0:
    raise Exception(f"{missing_date} sales have a date_key not in dim_date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# save ( if every guard passed)
(fact.withColumn("_processed_at", F.current_timestamp())
    .write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ppd.fact_sales"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
