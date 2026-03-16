# Databricks notebook source
from pyspark.sql.types import *

schema = StructType([
    StructField("listing_id", StringType(), True),
    StructField("price", LongType(), True),
    StructField("currency", StringType(), True),
    StructField("city", StringType(), True),
    StructField("address", StringType(), True),
    StructField("rooms", StringType(), True),
    StructField("condition", StringType(), True),
    StructField("area_m2", StringType(), True),
    StructField("listing_type", StringType(), True),
    StructField("seller_type", StringType(), True),
    StructField("published_date", StringType(), True)
])

# COMMAND ----------

input_path = "/Volumes/workspace/iron/raw_files/raw_json/real_estate/"
checkpoint = "/Volumes/workspace/bronze/bronze_volume/real_estate/merrjep/checkpoint"
delta_path = "/Volumes/workspace/bronze/bronze_volume/real_estate/merrjep/query"

# COMMAND ----------

# DBTITLE 1,Cell 3
df_stream = ( spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .schema(schema)
    .option("cloudFiles.schemaLocation", checkpoint)
    .option("multiline", "true")
    .load(input_path)
)

# COMMAND ----------

df_stream.writeStream.format("delta")\
        .outputMode("append")\
        .option("checkpointLocation", checkpoint)\
        .trigger(availableNow=True)\
        .option("path", delta_path)\
        .start()