from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

DATA = "/opt/project/data"


def get_spark(app_name):
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.jars.ivy", "/home/airflow/.ivy")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(
        builder,
        extra_packages=["org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0"],
    ).getOrCreate()
