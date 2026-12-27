from pyspark import pipelines as dp
from pyspark.sql import Window, functions as F
from tagus_lib import build_order_lines

@dp.materialized_view(name="tagus.silver.products")
def silver_products():
    return (spark.read.table("tagus.bronze.products")
            .select("product_id", "product_name", "category", "size",
                    F.col("unit_price").cast("decimal(6,2)").alias("unit_price")))
    

@dp.materialized_view(name="tagus.silver.stores")
def silver_stores():
    return (spark.read.table("tagus.bronze.stores")
            .select("store_id", "store_name", "city", "country", "store_type"))
    

@dp.materialized_view(name="tagus.silver.order_lines")
@dp.expect("known_status", "status in ('completed', 'cancelled', 'refunded')")
@dp.expect_or_drop("positive_quantity", "quantity IS NOT NULL AND quantity > 0")
@dp.expect_or_drop("known_product", "product_name IS NOT NULL")
@dp.expect_or_fail("has_order_id", "order_id is NOT NULL")
def silver_order_lines(): 
        products =  spark.read.table("tagus.silver.products")
        return (build_order_lines(spark.read.table("tagus.bronze.orders"))
                .join(products.select("product_id", "product_name"), "product_id", "left"))        

@dp.materialized_view(name="tagus.silver.customers")
def silver_customers():
    w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
    return (spark.read.table("tagus.bronze.customers")
            .withColumn("row_number", F.row_number().over(w)).filter("row_number = 1")
            .select("customer_id", "first_name", "last_name",
                    F.lower(F.trim("email")).alias("email"),
                    "city",
                    F.when(F.upper(F.trim("country")).isin("PT", "PORTUGAL"), "Portugal")
                    .when(F.upper(F.trim("country")).isin("ES", "SPAIN"), "Spain").alias("country"),
                    "loyalty_tier"))











