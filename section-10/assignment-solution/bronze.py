from pyspark import pipelines as dp
from pyspark.sql import functions as F


LANDING = "/Volumes/tagus/raw/landing"

def with_load_metadata(df):
    return (df.withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("ingested_at", F.current_timestamp()))
    

@dp.table(name="tagus.bronze.orders", comment="Tagus orders, as delivered")
def bronze_orders():
    return with_load_metadata(spark.readStream.format("cloudFiles")
                              .option("cloudFiles.format", "json")
                              .load(f"{LANDING}/orders/"))

@dp.table(name="tagus.bronze.customers", comment="Tagus customers, as delivered")
def bronze_customers():
    return with_load_metadata(spark.readStream.format("cloudFiles")
                              .option("cloudFiles.format", "csv")
                              .option("header", True)
                              .load(f"{LANDING}/customers/"))

@dp.materialized_view(name="tagus.bronze.products")
def bronze_products():
    return spark.read.option("header", True).csv(f"{LANDING}/products/")


@dp.materialized_view(name="tagus.bronze.stores")
def bronze_stores():
    return spark.read.option("header", True).csv(f"{LANDING}/stores/")






