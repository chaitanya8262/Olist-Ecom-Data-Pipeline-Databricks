from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.functions import md5, concat_ws, sha2

SOURCE_PATH = "s3://olist-medilion/olist-medilion"

@dp.materialized_view(name="olist_catalog.bronze.orders", comment="Olist Orders Bronze")
def orders_bronze():
    return spark.read.format("csv").option("header","true").option("inferSchema","true").load(f"{SOURCE_PATH}/olist_orders_dataset.csv")

@dp.materialized_view(name="olist_catalog.bronze.customers", comment="Olist Customers Bronze")
def customers_bronze():
    return spark.read.format("csv").option("header","true").option("inferSchema","true").load(f"{SOURCE_PATH}/olist_customers_dataset.csv")

@dp.materialized_view(name="olist_catalog.bronze.order_items", comment="Olist Order Items Bronze")
def order_items_bronze():
    return spark.read.format("csv").option("header","true").option("inferSchema","true").load(f"{SOURCE_PATH}/olist_order_items_dataset.csv")

@dp.materialized_view(name="olist_catalog.bronze.order_payments", comment="Olist Payments Bronze")
def payments_bronze():
    return spark.read.format("csv").option("header","true").option("inferSchema","true").load(f"{SOURCE_PATH}/olist_order_payments_dataset.csv")

@dp.materialized_view(name="olist_catalog.bronze.order_reviews", comment="Olist Reviews Bronze")
def reviews_bronze():
    return spark.read.format("csv").option("header","true").option("inferSchema","true").load(f"{SOURCE_PATH}/olist_order_reviews_dataset.csv")

@dp.materialized_view(name="olist_catalog.bronze.products", comment="Olist Products Bronze")
def products_bronze():
    return spark.read.format("csv").option("header","true").option("inferSchema","true").load(f"{SOURCE_PATH}/olist_products_dataset.csv")

@dp.materialized_view(name="olist_catalog.bronze.sellers", comment="Olist Sellers Bronze")
def sellers_bronze():
    return spark.read.format("csv").option("header","true").option("inferSchema","true").load(f"{SOURCE_PATH}/olist_sellers_dataset.csv")

@dp.materialized_view(name="olist_catalog.bronze.geolocation", comment="Olist Geolocation Bronze")
def geolocation_bronze():
    return spark.read.format("csv").option("header","true").option("inferSchema","true").load(f"{SOURCE_PATH}/olist_geolocation_dataset.csv")

@dp.materialized_view(name="olist_catalog.bronze.category_translation", comment="Olist Category Translation Bronze")
def translation_bronze():
    return spark.read.format("csv").option("header","true").option("inferSchema","true").load(f"{SOURCE_PATH}/product_category_name_translation.csv")