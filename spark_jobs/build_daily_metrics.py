from pyspark.sql import functions as F
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("build_olist_daily_metrics").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

items = (
    spark.read
    .option("header", True)
    .csv("/workspace/data/real/olist_order_items_dataset.csv")
)

items.printSchema()
print(f"商品明细行数：{items.count()}")
items.select("order_id", "order_item_id", "price", "freight_value").show(5, truncate=False)

orders = (
    spark.read
    .option("header", True)
    .csv("/workspace/data/real/olist_orders_dataset.csv")
    .select("order_id", "order_status", "order_purchase_timestamp")
)

duplicate_order_rows = orders.count() - orders.select("order_id").distinct().count()
if duplicate_order_rows:
    raise ValueError(f"订单表有 {duplicate_order_rows} 条重复订单号")

unmatched_item_rows = items.join(
    orders.select("order_id"), on="order_id", how="left_anti"
).count()
if unmatched_item_rows:
    raise ValueError(f"有 {unmatched_item_rows} 条商品明细找不到订单")

print("输入检查通过：订单号唯一，所有商品明细都能匹配订单")

joined = items.join(orders, on="order_id", how="inner")
print(f"关联后的商品明细行数：{joined.count()}")
joined.select("order_id", "order_item_id", "order_status", "price").show(5, truncate=False)

daily = (
    joined
    .filter(~F.col("order_status").isin("canceled", "unavailable"))
    .withColumn("order_date", F.to_date("order_purchase_timestamp"))
    .withColumn(
        "item_amount",
        F.col("price").cast("decimal(18,2)")
        + F.col("freight_value").cast("decimal(18,2)")
    )
    .groupBy("order_date")
    .agg(
        F.count("*").alias("item_count"),
        F.countDistinct("order_id").alias("order_count"),
        F.sum("item_amount").alias("item_amount_total"),
    )
    .orderBy("order_date")
)

daily.show(10, truncate=False)
print("Spark 全量汇总：")
daily.agg(
    F.sum("item_count").alias("item_rows"),
    F.sum("order_count").alias("order_count"),
    F.sum("item_amount_total").alias("item_amount_total"),
).show(truncate=False)
output_path = "/workspace/data/processed/daily_order_metrics"
daily.write.mode("overwrite").parquet(output_path)
print(f"Parquet 已写入：{output_path}")
saved = spark.read.parquet(output_path)
print(f"Parquet 回读行数：{saved.count()}")
saved.printSchema()
saved.orderBy("order_date").show(3, truncate=False)
spark.stop()