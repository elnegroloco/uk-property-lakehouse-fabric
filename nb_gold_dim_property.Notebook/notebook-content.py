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
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

types = spark.createDataFrame(
    [("D", "Detached"), ("S", "Semi-detached"), ("T", "Terraced"),
     ("F", "Flat/Maisonette"), ("O", "Other")],
    ["property_type", "property_type_desc"])

tenures   = spark.createDataFrame([("Freehold",), ("Leasehold",), ("Unknown",)], ["tenure"])
new_build = spark.createDataFrame([(True,), (False,)], ["is_new_build"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

w = Window.orderBy("property_type", "tenure", "is_new_build")

dim_property = (types
    .crossJoin(tenures)
    .crossJoin(new_build)
    .withColumn("property_key", F.row_number().over(w))
    .select("property_key", "property_type", "property_type_desc", "tenure", "is_new_build")
)

print(dim_property.count())
dim_property.show(30, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS ppd")

(dim_property
    .withColumn("_processed_at", F.current_timestamp())
    .write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ppd.dim_property"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

p = spark.table("ppd.dim_property")
print(p.count())                                       # expect 30
print(p.select("property_key").distinct().count())    # expect 30, so every key is unique
p.orderBy("property_key").show(30, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
