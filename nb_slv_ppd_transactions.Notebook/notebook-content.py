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
# META         },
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

brz = spark.table("lh_bronze.ppd.brz_ppd_transactions")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

clean = (
    brz
    .withColumn("transaction_id", F.regexp_replace("transaction_id", "[{}]", ""))
    .withColumn("price", F.col("price").cast("long"))
    .withColumn("transfer_date", F.to_date(F.substring("date_of_transfer", 1, 10), "yyyy-MM-dd"))
    .withColumn("postcode", F.upper(F.trim("postcode")))
)

text_cols = ["paon", "saon", "street", "locality", "town_city", "district", "county"]
for c in text_cols:
    clean = clean.withColumn(c, F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c))))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

clean = (
    clean
    .withColumn("property_type_desc",
        F.when(F.col("property_type") == "D", "Detached")
         .when(F.col("property_type") == "S", "Semi-detached")
         .when(F.col("property_type") == "T", "Terraced")
         .when(F.col("property_type") == "F", "Flat/Maisonette")
         .when(F.col("property_type") == "O", "Other"))
    .withColumn("is_new_build", F.col("old_new") == "Y")
    .withColumn("tenure",
        F.when(F.col("duration") == "F", "Freehold")
         .when(F.col("duration") == "L", "Leasehold")
         .otherwise("Unknown"))
    .withColumn("is_standard_sale", F.col("ppd_category_type") == "A")
    .withColumn("sale_year", F.year("transfer_date"))
    .withColumn("sale_month", F.month("transfer_date"))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

postcode_regex = r"^[A-Z]{1,2}[0-9][A-Z0-9]? [0-9][A-Z]{2}$"

clean = (
    clean
    .withColumn("dq_error",
        F.when(F.col("transaction_id").isNull(), "missing_transaction_id")
         .when(F.col("price").isNull() | (F.col("price") <= 0), "invalid_price")
         .when(F.col("transfer_date").isNull(), "invalid_date")
         .when(F.col("property_type").isNull() |
               ~F.col("property_type").isin("D", "S", "T", "F", "O"), "invalid_property_type"))
    .withColumn("is_valid_postcode",
        F.coalesce(F.col("postcode").rlike(postcode_regex), F.lit(False)))
    .withColumn("is_price_outlier", (F.col("price") < 10000) | (F.col("price") > 10000000))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

w = Window.partitionBy("transaction_id").orderBy(F.col("_ingested_at").desc())

clean = (
    clean
    .withColumn("_rn", F.row_number().over(w))
    .withColumn("dq_error",
        F.coalesce(F.col("dq_error"), F.when(F.col("_rn") > 1, "duplicate")))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

valid    = clean.filter(F.col("dq_error").isNull())
rejected = clean.filter(F.col("dq_error").isNotNull())

silver_cols = [
    "transaction_id", "price", "transfer_date", "sale_year", "sale_month",
    "postcode", "is_valid_postcode", "property_type", "property_type_desc",
    "is_new_build", "duration", "tenure", "ppd_category_type", "is_standard_sale",
    "record_status", "paon", "saon", "street", "locality", "town_city",
    "district", "county", "_source_file", "_ingested_at", "is_price_outlier"
]

spark.sql("CREATE SCHEMA IF NOT EXISTS ppd")

(valid.select(silver_cols)
    .withColumn("_processed_at", F.current_timestamp())
    .write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ppd.slv_ppd_transactions"))

(rejected
    .withColumn("_processed_at", F.current_timestamp())
    .write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ppd.slv_ppd_quarantine"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

b = brz.count()
s = spark.table("ppd.slv_ppd_transactions").count()
q = spark.table("ppd.slv_ppd_quarantine").count()
print(f"Bronze: {b} | Silver: {s} | Quarantine: {q} | Balanced: {b == s + q}")

spark.table("ppd.slv_ppd_quarantine").groupBy("dq_error").count().show()
spark.table("ppd.slv_ppd_transactions").groupBy("is_valid_postcode").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

slv = spark.table("ppd.slv_ppd_transactions")

# Median price: standard sales vs Category B
slv.groupBy("is_standard_sale").agg(
    F.count("*").alias("sales"),
    F.expr("percentile_approx(price, 0.5)").alias("median_price"),
    F.min("price").alias("min_price"),
    F.max("price").alias("max_price")
).show()

# Where do the tiny prices come from?
slv.filter(F.col("price") < 10000).groupBy("ppd_category_type", "property_type").count().show()

# The 10 biggest sales
slv.orderBy(F.desc("price")).select(
    "price", "property_type", "ppd_category_type", "town_city", "transfer_date"
).show(10, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("ppd.slv_ppd_transactions").groupBy("is_price_outlier", "ppd_category_type").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

slv = spark.table("ppd.slv_ppd_transactions").filter("is_standard_sale = true AND is_price_outlier = false")
w2 = Window.partitionBy("town_city").orderBy(F.desc("price"))

(slv.withColumn("rn", F.row_number().over(w2))
    .filter("rn = 1")
    .select("town_city", "price", "property_type_desc", "transfer_date")
    .orderBy(F.desc("price"))
    .show(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
