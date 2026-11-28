
import sys

from pyspark.context import SparkContext
from pyspark.sql.functions import col, concat_ws, explode
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions


# 1. Initialize Glue
args = getResolvedOptions(sys.argv, ["JOB_NAME","bucket_key"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# 2. S3 Configuration
BUCKET = args["bucket_key"]

BRONZE = f"s3://{BUCKET}/Bronze"
SILVER = f"s3://{BUCKET}/Silver"


# 3. Read Bronze Data
products_df = spark.read.option("multiLine", True).json(
    f"{BRONZE}/products/"
)

users_df = spark.read.option("multiLine", True).json(
    f"{BRONZE}/users/"
)

carts_df = spark.read.option("multiLine", True).json(
    f"{BRONZE}/carts/"
)


# 4. Products Transformation
products_silver = (
    products_df
    .select(
        "id", "title", "category", "brand",
        "price", "rating", "stock"
    )
    .dropDuplicates(["id"])
)


# 5. Users Transformation
users_silver = (
    users_df
    .select(
        "id", "firstName", "lastName",
        "email", "age", "gender", "address"
    )
    .withColumn(
        "full_address",
        concat_ws(
            ", ",
            col("address.address"),
            col("address.city"),
            col("address.country")
        )
    )
    .drop("address")
    .dropDuplicates(["id"])
)


# 6. Carts Transformation
carts_silver = (
    carts_df
    .select(
        "id", "userId", "total",
        "discountedTotal", "totalQuantity",
        explode("products").alias("product")
    )
    .select(
        "id", "userId", "total",
        "discountedTotal", "totalQuantity",
        col("product.id").alias("productId"),
        col("product.title").alias("productTitle"),
        col("product.price").alias("price"),
        col("product.quantity").alias("quantity"),
        col("product.discountedTotal").alias("productDiscountedTotal")
    )
    .dropDuplicates(["id", "productId"])
)


# 7. Write Silver Data to S3 as Parquet
products_silver.write.mode("overwrite").parquet(
    f"{SILVER}/products/"
)

users_silver.write.mode("overwrite").parquet(
    f"{SILVER}/users/"
)

carts_silver.write.mode("overwrite").parquet(
    f"{SILVER}/carts/"
)


print("Silver transformation completed successfully!")

job.commit()
