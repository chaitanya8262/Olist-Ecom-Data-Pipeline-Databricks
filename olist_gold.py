from pyspark import pipelines as dp
from pyspark.sql.functions import sum, count, col

@dp.materialized_view(
    name="olist_catalog.gold.daily_sales_performance",
    comment="Gold layer - Daily sales revenue and total order counts"
)
def daily_sales_gold():
    # Reading data from the Silver table
    silver_df = spark.read.table("olist_catalog.silver.master_orders_clean")
    
    # Grouping by purchase timestamp to calculate daily metrics
    gold_df = silver_df.groupBy("order_purchase_timestamp") \
                       .agg(
                           sum("payment_value").alias("total_revenue"),
                           count("order_id").alias("total_orders_placed")
                       )
    return gold_df