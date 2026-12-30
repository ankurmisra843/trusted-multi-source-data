from pyspark.sql import functions as F

from common import DATA, get_spark

spark = get_spark("gold")
schema = "order_id STRING, status STRING, amount DOUBLE"
(
    spark.read.format("delta").load(f"{DATA}/bronze/orders")
    .select(F.from_json("raw", schema).alias("o"))
    .select("o.*")
    .dropDuplicates(["order_id"])
    .groupBy("status")
    .agg(F.count("*").alias("orders"),
         F.round(F.sum("amount"), 2).alias("amount"))
    .write.format("delta").mode("overwrite")
    .save(f"{DATA}/gold/order_totals")
)
spark.stop()
