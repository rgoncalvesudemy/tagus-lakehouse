from pyspark.sql import functions as F

def parse_ts(col):

    return F.coalesce(F.try_to_timestamp(col, F.lit("yyyy-MM-dd'T'HH:mm:ss")), F.try_to_timestamp(col, F.lit("dd/MM/yyyy HH:mm")))


ITEMS_SCHEMA = "ARRAY<STRUCT<product_id: STRING, quantity: INTEGER, unit_price: DECIMAL(6,2)>>"

def build_order_lines(order):

    return (order
            .dropDuplicates(["order_id"])
            .withColumn("order_ts", parse_ts("order_ts"))
            .withColumn("status", F.lower(F.trim("status")))
            .select("order_id", "order_ts", "store_id", "customer_id", "channel", "status"
                    , F.explode(F.from_json("items", ITEMS_SCHEMA)).alias("i"))
            .select("*", 
                    F.col("i.product_id").alias("product_id")
                    , F.col("i.quantity").alias("quantity")
                    , F.col("i.unit_price").cast("decimal(6,2)").alias("unit_price"))      
            .drop("i")
            .withColumn("line_total", F.col("quantity") * F.col("unit_price"))      
            )