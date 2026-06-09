from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp, when

@dp.materialized_view(
    name="olist_catalog.silver.master_orders",
    comment="Olist Master Orders Silver"
)
def master_orders_silver():
    # 1. Tables 
    orders      = spark.read.table("olist_catalog.bronze.orders")
    customers   = spark.read.table("olist_catalog.bronze.customers")
    payments    = spark.read.table("olist_catalog.bronze.order_payments")
    reviews     = spark.read.table("olist_catalog.bronze.order_reviews")
    items       = spark.read.table("olist_catalog.bronze.order_items")
    products    = spark.read.table("olist_catalog.bronze.products")
    sellers     = spark.read.table("olist_catalog.bronze.sellers")
    translation = spark.read.table("olist_catalog.bronze.category_translation")

    # 2. Joins 
    master = orders \
        .join(customers,   "customer_id",           "left") \
        .join(payments,    "order_id",               "left") \
        .join(reviews,     "order_id",               "left") \
        .join(items,       "order_id",               "left") \
        .join(products,    "product_id",             "left") \
        .join(translation, "product_category_name",  "left") \
        .join(sellers,     "seller_id",              "left")

    # 3. Null values logic 
    master = master.dropna(subset=["order_id", "customer_id"])

    master = master.fillna({
        "product_category_name": "unknown",
        "product_category_name_english": "unknown",
        "customer_city": "unknown",
        "customer_state": "unknown",
        "seller_city": "unknown",
        "seller_state": "unknown"
    })

    master = master.fillna({
        "price": 0.0,
        "freight_value": 0.0,
        "payment_value": 0.0,
        "review_score": 5,
        "product_weight_g": 0,
        "product_length_cm": 0,
        "product_height_cm": 0,
        "product_width_cm": 0
    })

    master = master.withColumn(
        "order_delivered_customer_date",
        when(
            col("order_delivered_customer_date").isNull() & (col("order_status") == "delivered"), 
            col("order_estimated_delivery_date")
        ).otherwise(col("order_delivered_customer_date"))
    )

  
    return master