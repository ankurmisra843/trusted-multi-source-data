import os

from common import DATA, get_spark

spark = get_spark("bronze")
(
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
    .selectExpr("CAST(value AS STRING) AS raw", "timestamp AS kafka_ts")
    .writeStream.format("delta")
    .option("checkpointLocation", f"{DATA}/checkpoints/orders")
    .trigger(availableNow=True)
    .start(f"{DATA}/bronze/orders")
    .awaitTermination()
)
spark.stop()
