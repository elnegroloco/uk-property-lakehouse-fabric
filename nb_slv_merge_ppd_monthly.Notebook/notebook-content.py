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

# PARAMETERS CELL ********************

# which monthly file to process (the pipeline overwrites this)
source_file = "pp-monthly-2026-10.csv"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# cleaning rules
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def clean_ppd(df):
    df = (df
        .withColumn("transaction_id", F.regexp_replace("transaction_id", "[{}]", ""))
        .withColumn("price", F.col("price").cast("long"))
        .withColumn("transfer_date", F.to_date(F.substring("date_of_transfer", 1, 10), "yyyy-MM-dd"))
        .withColumn("postcode", F.upper(F.trim("postcode"))))

    for c in ["paon", "saon", "street", "locality", "town_city", "district", "county"]:
        df = df.withColumn(c, F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c))))

    postcode_regex = r"^[A-Z]{1,2}[0-9][A-Z0-9]? [0-9][A-Z]{2}$"

    df = (df
        .withColumn("property_type_desc",
            F.when(F.col("property_type") == "D", "Detached")
             .when(F.col("property_type") == "S", "Semi-detached")
             .when(F.col("property_type") == "T", "Terraced")
             .when(F.col("property_type") == "F", "Flat/Maisonette")
             .when(F.col("property_type") == "O", "Other"))
        .withColumn("is_new_build", F.col("old_new") == "Y")
        .withColumn("tenure", F.when(F.col("duration") == "F", "Freehold")
                               .when(F.col("duration") == "L", "Leasehold")
                               .otherwise("Unknown"))
        .withColumn("is_standard_sale", F.col("ppd_category_type") == "A")
        .withColumn("sale_year", F.year("transfer_date"))
        .withColumn("sale_month", F.month("transfer_date"))
        .withColumn("is_valid_postcode",
            F.coalesce(F.col("postcode").rlike(postcode_regex), F.lit(False)))
        .withColumn("is_price_outlier",
            (F.col("price") < 10000) | (F.col("price") > 10000000))
        .withColumn("dq_error",
            F.when(F.col("record_status") == "D", None)
             .when(F.col("transaction_id").isNull(), "missing_transaction_id")
             .when(F.col("price").isNull() | (F.col("price") <= 0), "invalid_price")
             .when(F.col("transfer_date").isNull(), "invalid_date")
             .when(F.col("property_type").isNull() |
                   ~F.col("property_type").isin("D", "S", "T", "F", "O"), "invalid_property_type")))
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# read this month's batch from Bronze - GUARD: stop if it's empty
raw = (spark.table("lh_bronze.ppd.brz_ppd_monthly_changes")
       .filter(F.col("_source_file") == source_file))

batch_rows = raw.count()

if batch_rows == 0:
    raise Exception(f"No rows found in Bronze for source_file = {source_file}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# clean, keep 2020+ only, one instruction per sale (D > C > A), split valid/rejected
changes = clean_ppd(raw).filter(F.col("transfer_date") >= "2020-01-01")

priority = (F.when(F.col("record_status") == "D", 1)
             .when(F.col("record_status") == "C", 2)
             .otherwise(3))
w = Window.partitionBy("transaction_id").orderBy(priority)
changes = changes.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")

valid    = changes.filter(F.col("dq_error").isNull())
rejected = changes.filter(F.col("dq_error").isNotNull())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# apply the changes to Silver with MERGE
silver_cols = [
    "transaction_id", "price", "transfer_date", "sale_year", "sale_month", "postcode",
    "is_valid_postcode", "property_type", "property_type_desc", "is_new_build", "duration",
    "tenure", "ppd_category_type", "is_standard_sale", "record_status", "paon", "saon",
    "street", "locality", "town_city", "district", "county", "_source_file", "_ingested_at",
    "is_price_outlier"
]

(valid.select(silver_cols)
      .withColumn("_processed_at", F.current_timestamp())
      .createOrReplaceTempView("changes"))

result = spark.sql("""
    MERGE INTO ppd.slv_ppd_transactions AS t
    USING changes AS s
    ON t.transaction_id = s.transaction_id
    WHEN MATCHED AND s.record_status = 'D' THEN DELETE
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED AND s.record_status <> 'D' THEN INSERT *
""")

result.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# save rejected rows to quarantine (if there are any)
rejected_rows = rejected.count()

if rejected_rows > 0:
    (rejected
        .withColumn("_processed_at", F.current_timestamp())
        .write.format("delta").mode("append")
        .option("mergeSchema", "true")
        .saveAsTable("ppd.slv_ppd_quarantine"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
