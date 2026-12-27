from pyspark import pipelines as dp
from pyspark.sql import functions as F


# same if, same key, on every refresh
def key(col):
    return F.xxhash64(col)


@dp.materialized_view(name="tagus.gold.dim_product")
def dim_product():
    return (spark.read.table("tagus.silver.products")
            .select(key("product_id").alias("product_key"), "product_id"
                    , "product_name", "category", "size"))
    

@dp.materialized_view(name="tagus.gold.dim_store")
def dim_store():
    return (spark.read.table("tagus.silver.stores")
            .select(key("store_id").alias("store_key"), "store_id"
                    , "store_name", "city", "country", "store_type"))


@dp.materialized_view(name="tagus.gold.dim_customer")
def dim_customer():
    customers = (spark.read.table("tagus.silver.customers")
                 .select(key("customer_id").alias("customer_key"),
                         "customer_id", F.concat_ws(" ", "first_name", "last_name").alias("full_name"), "city", "loyalty_tier"))
    
    walk_in = spark.range(1).select(
        F.lit(-1).cast("bigint").alias("customer_key"), 
        F.lit("WALK-IN").alias("customer_id"), F.lit("Walk-in customer").alias("full_name"), F.lit(None).cast("string").alias("city"), F.lit(None).cast("string").alias("loyalty_tier")
    )
    
    return walk_in.unionByName(customers)
    

@dp.materialized_view(name="tagus.gold.dim_date")
def dim_date():
    return spark.sql("""
    SELECT
        CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key, d AS date, year(d) as year, month(d) as month, date_format(d, 'EEEE') as weekday, dayofweek(d) in (1,7) as IS_WEEKEND
        FROM
            (SELECT
                explode(sequence(DATE'2026-01-01', DATE'2026-12-31', INTERVAL 1 day)) AS d
            ) AS t
    """)


@dp.materialized_view(name="tagus.gold.fact_sales")
def fact_sales():

    known = (spark.read.table("tagus.silver.customers")
             .select("customer_id", F.lit(True).alias("known")))
    
    return (spark.read.table("tagus.silver.order_lines")
            .filter("status = 'completed'") 
            .join(known, "customer_id", "left") # walk-ins and not-yet-lnown ids -> -1
            .select(F.date_format("order_ts", "yyyyMMdd").cast("int").alias("date_key"),
                                  key("store_id").alias("store_key"),
                                  key("product_id").alias("product_key"),
                                  F.when(F.col("known").isNull(), F.lit(-1).cast("bigint")).otherwise(key("customer_id")).alias("customer_key"),
                                  "order_id",
                                  "quantity",
                                  "line_total"
                                  ))
    



@dp.materialized_view(name="tagus.gold.daily_store_sales")
def daily_store_sales():
    return (spark.read.table("tagus.silver.order_lines")
            .filter("status = 'completed'")
            .groupBy("store_id", F.to_date("order_ts").alias("order_date"))
            .agg(F.sum("line_total").alias("revenue"),
                 F.countDistinct("order_id").alias("orders")))