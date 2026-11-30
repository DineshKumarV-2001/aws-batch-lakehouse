
import sys

from pyspark.context import SparkContext
from pyspark.sql.functions import col, sum, countDistinct, round, concat_ws
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions


# Initialize Glue
args = getResolvedOptions(sys.argv, ["JOB_NAME", "bucket_key"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# S3 Configuration
BUCKET = args["bucket_key"]

SILVER = f"s3://{BUCKET}/Silver"
GOLD = f"s3://{BUCKET}/Gold"


# Read Silver Data
products = spark.read.parquet(f"{SILVER}/products/")
users = spark.read.parquet(f"{SILVER}/users/")
carts = spark.read.parquet(f"{SILVER}/carts/")


# select required columns
products = products.select(col("id").alias("productId"), col("title").alias("productTitle"), "category","brand","rating")
users = users.select(col("id").alias("userId"), "firstName","lastName", "email","age","full_address")
carts = carts.select(col("id").alias("cartId"), "userId","productId","quantity","price","productDiscountedTotal")

# Join Datasets
final_df = carts.join(users,on= "userId", how="inner")\
                .join(products, on="productId", how="inner")  
                
# Product Performance
product_performance = final_df.groupBy(
    "productId","productTitle", "category", "brand").agg(
                    countDistinct("cartId").alias("total_orders"),
                    sum("quantity").alias("units_sold"),
                    round(sum(col("quantity")*col("price")),2).alias("gross_sales"),
                    round(sum("productDiscountedTotal"),2).alias("net_sales"),
                    round(sum("rating"),2).alias("total_rating")
)

# category performance 
category_performance = final_df.groupBy(
    "category").agg(
                    countDistinct("cartId").alias("total_orders"),
                    sum("quantity").alias("units_sold"),
                    round(sum("productDiscountedTotal"),2).alias("net_sales")
)

# customer perfomance : : How much does each customer purchase?
customer_summary = final_df.groupBy(
    "userId", "firstName", "lastName", "email", col("full_address").alias("address")
).agg(
    countDistinct("cartId").alias("total_orders"),
    sum("quantity").alias("total_items"),
    round(sum("productDiscountedTotal"),2).alias("total_spent")
).withColumn(
    "average_order_value",
    round(col("total_spent") / col("total_orders"), 2)
)

# Write Agggregated Data to Gold
product_performance.write.mode("overwrite").parquet(f"{GOLD}/product_performance/")
category_performance.write.mode("overwrite").parquet(f"{GOLD}/category_performance/")
customer_summary.write.mode("overwrite").parquet(f"{GOLD}/customer_summary/")

# Commit Glue JOB
job.commit()    