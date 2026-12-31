"""P1 Silver layer: type enforcement, ID normalization, deduplication, quarantine.

Reads bronze tables, validates/cleans data, sends bad rows to quarantine with
a reason, and writes clean data to silver Delta tables.

Key rules (ad_spend):
  - campaign_id must be non-null and match ^CAMP-\\d{4}$ (known variants like
    CAMP-XXXX-ALT are normalized to CAMP-XXXX; typos/numeric IDs are rejected).
  - date must parse to a date (ISO, DD/MM/YYYY, or MM/DD/YYYY HH:MM:SS).
  - spend must be a valid number >= 0 (strings converted; negative = refund).

Key rules (crm_leads):
  - campaign_id must be non-null and match ^CAMP-\\d{4}$ (normalized as above).
  - lead_id must be non-null.
  - status must be non-null and one of the known set.
  - created_at parsed to timestamp (multiple formats).

Quarantine: bad rows written to {DATA}/p1/quarantine/<table>_<reason>.parquet
with all original columns + quarantine_reason.
"""
import os
import re

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import DATA, get_spark

BRONZE = f"{DATA}/p1/bronze"
SILVER = f"{DATA}/p1/silver"
QUARANTINE = f"{DATA}/p1/quarantine"

CAMP_PATTERN = re.compile(r"^CAMP-\d{4}$")
VALID_STATUSES = {"new", "contacted", "qualified", "proposal", "won", "lost"}


def normalize_campaign_id(cid: str | None) -> str | None:
    if cid is None:
        return None
    cid = cid.strip()
    if cid.endswith("-ALT"):
        cid = cid[:-4]
    return cid if CAMP_PATTERN.match(cid) else None


def parse_date_any(s: str | None) -> str | None:
    if not s:
        return None
    s = s.strip()
    if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
        return s
    m = re.match(r"^(\d{2})/(\d{2})/(\d{4})$", s)
    if m:
        return f"{m.group(3)}-{m.group(2)}-{m.group(1)}"
    m = re.match(r"^(\d{2})/(\d{2})/(\d{4}) (\d{2}):(\d{2}):(\d{2})$", s)
    if m:
        return f"{m.group(3)}-{m.group(1)}-{m.group(2)}"
    return None


def parse_timestamp_any(s: str | None) -> str | None:
    if not s:
        return None
    s = s.strip()
    if re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$", s):
        return s
    if re.match(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$", s):
        return s.replace(" ", "T")
    m = re.match(r"^(\d{2})/(\d{2})/(\d{4}) (\d{2}):(\d{2}):(\d{2})$", s)
    if m:
        return f"{m.group(3)}-{m.group(1)}-{m.group(2)}T{m.group(4)}:{m.group(5)}:{m.group(6)}"
    if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
        return s + "T00:00:00"
    return None


def parse_spend(s: str | None):
    if s is None:
        return None
    try:
        val = float(str(s).strip())
    except ValueError:
        return None
    return val if val >= 0 else None


def normalize_ad_spend_columns(df: DataFrame) -> DataFrame:
    cols = set(df.columns)
    if "amount" in cols and "spend" not in cols:
        df = df.withColumnRenamed("amount", "spend")
    if "source" in cols and "channel" not in cols:
        df = df.withColumnRenamed("source", "channel")
    return df


def normalize_crm_columns(df: DataFrame) -> DataFrame:
    cols = set(df.columns)
    if "channel" in cols and "source" not in cols:
        df = df.withColumnRenamed("channel", "source")
    if "lead_status" in cols and "status" not in cols:
        df = df.withColumnRenamed("lead_status", "status")
    if "created_date" in cols and "created_at" not in cols:
        df = df.withColumnRenamed("created_date", "created_at")
    return df


def write_quarantine(df: DataFrame, table: str, reason: str):
    path = os.path.join(QUARANTINE, f"{table}_{reason}")
    df = df.withColumn("quarantine_reason", F.lit(reason))
    df.write.format("parquet").mode("overwrite").save(path)
    print(f"  quarantine {table}: {reason} -> {df.count()} rows -> {path}")


def process_ad_spend(spark) -> DataFrame:
    df = spark.read.format("delta").load(f"{BRONZE}/ad_spend")
    df = normalize_ad_spend_columns(df)

    norm_udf = F.udf(normalize_campaign_id, T.StringType())
    df = df.withColumn("campaign_id_norm", norm_udf(F.col("campaign_id")))
    date_udf = F.udf(parse_date_any, T.StringType())
    df = df.withColumn("date_parsed", date_udf(F.col("date")))
    spend_udf = F.udf(parse_spend, T.DoubleType())
    df = df.withColumn("spend_parsed", spend_udf(F.col("spend")))

    bad_cid = df.filter(F.col("campaign_id_norm").isNull())
    if bad_cid.count():
        write_quarantine(bad_cid, "ad_spend", "invalid_campaign_id")
    df = df.filter(F.col("campaign_id_norm").isNotNull())

    bad_date = df.filter(F.col("date_parsed").isNull())
    if bad_date.count():
        write_quarantine(bad_date, "ad_spend", "invalid_date")
    df = df.filter(F.col("date_parsed").isNotNull())

    bad_spend = df.filter(F.col("spend_parsed").isNull())
    if bad_spend.count():
        write_quarantine(bad_spend, "ad_spend", "invalid_spend")
    df = df.filter(F.col("spend_parsed").isNotNull())

    clean_cols = ["campaign_id_norm", "date_parsed", "spend_parsed", "channel"]
    df = df.dropDuplicates(clean_cols)

    window = Window.partitionBy("campaign_id_norm", "date_parsed").orderBy("load_ts")
    df = df.withColumn("rn", F.row_number().over(window)).filter(F.col("rn") == 1).drop("rn")

    silver = df.select(
        F.col("campaign_id_norm").alias("campaign_id"),
        F.col("date_parsed").alias("date"),
        F.col("spend_parsed").alias("spend"),
        F.col("channel"),
        F.col("source_file"),
        F.col("load_ts"),
    )
    silver.write.format("delta").mode("overwrite").save(f"{SILVER}/ad_spend")
    print(f"silver ad_spend: {silver.count()} rows")
    return silver


def process_crm_leads(spark) -> DataFrame:
    df = spark.read.format("delta").load(f"{BRONZE}/crm_leads")
    df = normalize_crm_columns(df)

    norm_udf = F.udf(normalize_campaign_id, T.StringType())
    df = df.withColumn("campaign_id_norm", norm_udf(F.col("campaign_id")))
    ts_udf = F.udf(parse_timestamp_any, T.StringType())
    df = df.withColumn("created_at_parsed", ts_udf(F.col("created_at")))

    bad_cid = df.filter(F.col("campaign_id_norm").isNull())
    if bad_cid.count():
        write_quarantine(bad_cid, "crm_leads", "invalid_campaign_id")
    df = df.filter(F.col("campaign_id_norm").isNotNull())

    bad_lead = df.filter(F.col("lead_id").isNull() | (F.trim(F.col("lead_id")) == ""))
    if bad_lead.count():
        write_quarantine(bad_lead, "crm_leads", "missing_lead_id")
    df = df.filter(F.col("lead_id").isNotNull() & (F.trim(F.col("lead_id")) != ""))

    bad_status = df.filter(F.col("status").isNull())
    if bad_status.count():
        write_quarantine(bad_status, "crm_leads", "missing_status")
    df = df.filter(F.col("status").isNotNull())

    bad_status_val = df.filter(~F.lower(F.col("status")).isin(VALID_STATUSES))
    if bad_status_val.count():
        write_quarantine(bad_status_val, "crm_leads", "invalid_status")
    df = df.filter(F.lower(F.col("status")).isin(VALID_STATUSES))

    bad_ts = df.filter(F.col("created_at_parsed").isNull())
    if bad_ts.count():
        write_quarantine(bad_ts, "crm_leads", "invalid_created_at")
    df = df.filter(F.col("created_at_parsed").isNotNull())

    clean_cols = ["campaign_id_norm", "lead_id", "source", "status", "created_at_parsed"]
    df = df.dropDuplicates(clean_cols)

    window = Window.partitionBy("lead_id").orderBy("load_ts")
    df = df.withColumn("rn", F.row_number().over(window)).filter(F.col("rn") == 1).drop("rn")

    silver = df.select(
        F.col("campaign_id_norm").alias("campaign_id"),
        F.col("lead_id"),
        F.col("source"),
        F.col("status"),
        F.col("created_at_parsed").alias("created_at"),
        F.col("source_file"),
        F.col("load_ts"),
    )
    silver.write.format("delta").mode("overwrite").save(f"{SILVER}/crm_leads")
    print(f"silver crm_leads: {silver.count()} rows")
    return silver


def main():
    spark = get_spark("p1_silver")
    process_ad_spend(spark)
    process_crm_leads(spark)
    spark.stop()


if __name__ == "__main__":
    main()
