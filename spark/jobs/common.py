import os

from pyspark.sql import SparkSession

SPARK_VERSION = "3.5.8"
ICEBERG_VERSION = "1.10.1"



def create_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions."
            "IcebergSparkSessionExtensions",
        )
        .config("spark.sql.defaultCatalog", "lakekeeper")
        .config(
            "spark.sql.catalog.lakekeeper",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(
            "spark.sql.catalog.lakekeeper.type",
            "rest",
        )
        .config(
            "spark.sql.catalog.lakekeeper.uri",
            os.getenv(
                "LAKEKEEPER_URI",
                "http://lakekeeper:8181/catalog",
            ),
        )
        .config(
            "spark.sql.catalog.lakekeeper.warehouse",
            os.getenv("LAKEKEEPER_WAREHOUSE", "lab-warehouse"),
        )
        .config(
            "spark.sql.catalog.lakekeeper.token",
            os.getenv("LAKEKEEPER_TOKEN", "dummy"),
        )
        .config(
            "spark.sql.catalog.lakekeeper.header."
            "X-Iceberg-Access-Delegation",
            "vended-credentials",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
    )

    return builder.getOrCreate()
