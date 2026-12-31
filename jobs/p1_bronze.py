"""P1 Bronze layer: load raw landing files into Delta.

Bronze keeps the raw values exactly as they arrived (all columns kept as
strings) and adds two metadata columns: the source file name and the load
timestamp.

Idempotent: a rerun overwrites the bronze table with the current contents
of the landing file, so row counts never grow.
"""
import os

from pyspark.sql import functions as F

from common import DATA, get_spark

LANDING = f"{DATA}/p1/landing"
BRONZE = f"{DATA}/p1/bronze"


def load_ad_spend(spark):
    """ad_spend.csv -> bronze Delta table (raw strings + metadata)."""
    path = f"{LANDING}/ad_spend.csv"
    df = (
        spark.read.csv(path, header=True)  # no inferSchema: everything stays a string
        .withColumn("source_file", F.lit(os.path.basename(path)))
        .withColumn("load_ts", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").save(f"{BRONZE}/ad_spend")
    print(f"bronze ad_spend loaded: {df.count()} rows, columns={df.columns}")


def load_crm_leads(spark):
    """crm_leads.json -> bronze Delta table (raw values + metadata)."""
    path = f"{LANDING}/crm_leads.json"
    df = (
        spark.read.json(path)
        .withColumn("source_file", F.lit(os.path.basename(path)))
        .withColumn("load_ts", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").save(f"{BRONZE}/crm_leads")
    print(f"bronze crm_leads loaded: {df.count()} rows, columns={df.columns}")


def main():
    spark = get_spark("p1_bronze")
    load_ad_spend(spark)
    load_crm_leads(spark)
    spark.stop()


if __name__ == "__main__":
    main()