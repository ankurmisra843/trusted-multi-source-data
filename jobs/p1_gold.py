"""P1 Gold layer: join silver sources and aggregate campaign daily metrics.

Idempotent: overwrites the gold Delta table.
"""
from pyspark.sql import functions as F

from common import DATA, get_spark

SILVER = f"{DATA}/p1/silver"
GOLD = f"{DATA}/p1/gold"


def main():
    spark = get_spark("p1_gold")
    ad = spark.read.format("delta").load(f"{SILVER}/ad_spend")
    crm = spark.read.format("delta").load(f"{SILVER}/crm_leads")

    # Join ad spend to CRM leads on campaign_id (left join keeps spend rows
    # even when no leads exist for that campaign).
    leads_by_campaign = crm.groupBy("campaign_id").agg(
        F.count("*").alias("leads_count"),
        F.countDistinct("lead_id").alias("unique_leads"),
    )

    metrics = (
        ad.groupBy("campaign_id", "date")
        .agg(
            F.sum("spend").alias("total_spend"),
            F.count("*").alias("spend_records"),
        )
        .join(leads_by_campaign, on="campaign_id", how="left")
        .fillna(0, subset=["leads_count", "unique_leads"])
        .withColumn("cost_per_lead",
                    F.when(F.col("leads_count") > 0,
                           F.col("total_spend") / F.col("leads_count"))
                    .otherwise(None))
        .orderBy("campaign_id", "date")
    )

    metrics.write.format("delta").mode("overwrite").save(f"{GOLD}/campaign_daily_metrics")
    print(f"gold campaign_daily_metrics: {metrics.count()} rows")
    spark.stop()


if __name__ == "__main__":
    main()
