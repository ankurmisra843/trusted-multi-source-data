#!/usr/bin/env python3
"""
Generate deliberately dirty multi-source campaign data.

Sources:
- Ad spend: CSV with columns [campaign_id, date, spend, channel]
- CRM leads: JSON lines with columns [campaign_id, lead_id, source, status, created_at]

Dirty characteristics:
- Duplicates (exact and near-duplicates)
- Null/missing values
- Inconsistent campaign IDs (different formats, typos, missing)
- Column name variations
- Type mismatches (strings in numeric fields, etc.)
- Date format inconsistencies
"""
from __future__ import annotations

import json
import os
import random
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd

try:
    from common import DATA as _DATA
except Exception:  # running outside the Airflow container (no pyspark/delta)
    _DATA = "data"

# Seed for reproducibility
SEED = 42
random.seed(SEED)

# --- Constants ---
NUM_CAMPAIGNS = 50
NUM_ROWS = 5000
LANDING_DIR = Path(_DATA) / "p1" / "landing"
LANDING_DIR.mkdir(parents=True, exist_ok=True)

# Real campaign IDs that will appear in both sources (mostly)
BASE_CAMPAIGN_IDS = [f"CAMP-{i:04d}" for i in range(1, NUM_CAMPAIGNS + 1)]
# Some alternate IDs that only appear in one source (mismatched)
ALT_CAMPAIGN_IDS = [f"CAMP-{i:04d}-ALT" for i in range(1, 11)]
# Typo variants
TYPO_CAMPAIGN_IDS = [f"CAMP-{i:04d}" for i in range(1, 6)]


def random_date(start: date, end: date) -> date:
    """Random date between start and end inclusive."""
    delta = end - start
    return start + timedelta(days=random.randint(0, delta.days))


def maybe_null(value, null_prob: float = 0.05):
    """Return None with given probability, else value."""
    return None if random.random() < null_prob else value


def introduce_typos(s: str, prob: float = 0.1) -> str:
    """Randomly introduce typos into a string."""
    if random.random() > prob:
        return s
    chars = list(s)
    i = random.randrange(len(chars))
    t = random.choice(["del", "ins", "sub", "trans"])
    if t == "del" and len(chars) > 1:
        chars.pop(i)
    elif t == "ins":
        chars.insert(i, random.choice("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"))
    elif t == "sub":
        chars[i] = random.choice("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")
    elif t == "trans" and i + 1 < len(chars):
        chars[i], chars[i + 1] = chars[i + 1], chars[i]
    return "".join(chars)


def generate_ad_spend(rows: int) -> pd.DataFrame:
    """Generate ad spend CSV with dirty data."""
    records = []
    channels = ["google", "facebook", "linkedin", "tiktok", "twitter", "email", "display"]

    for _ in range(rows):
        r = random.random()
        if r < 0.70:
            cid = random.choice(BASE_CAMPAIGN_IDS)
        elif r < 0.85:
            cid = random.choice(ALT_CAMPAIGN_IDS)
        elif r < 0.92:
            cid = introduce_typos(random.choice(TYPO_CAMPAIGN_IDS))
        else:
            cid = None

        d = random_date(date(2023, 1, 1), date(2024, 12, 31))
        date_val = maybe_null(d, 0.03)
        if date_val and random.random() < 0.05:
            date_val = date_val.strftime("%d/%m/%Y")
        elif date_val:
            date_val = date_val.isoformat()

        spend = round(random.uniform(10, 50000), 2)
        if random.random() < 0.02:
            spend = -abs(spend)
        if random.random() < 0.03:
            spend = f"{spend}"
        spend = maybe_null(spend, 0.02)

        ch = random.choice(channels)
        if random.random() < 0.05:
            ch = ch.upper()
        elif random.random() < 0.05:
            ch = ch.capitalize()
        ch = maybe_null(ch, 0.03)

        records.append({"campaign_id": cid, "date": date_val, "spend": spend, "channel": ch})

    dup_count = int(rows * 0.05)
    records.extend(random.choices(records, k=dup_count))

    near_dup_count = int(rows * 0.02)
    for _ in range(near_dup_count):
        base = random.choice(records)
        records.append({
            "campaign_id": base["campaign_id"],
            "date": base["date"],
            "spend": round(base["spend"] * random.uniform(0.95, 1.05), 2) if isinstance(base["spend"], (int, float)) else base["spend"],
            "channel": base["channel"],
        })

    random.shuffle(records)
    df = pd.DataFrame(records)
    if random.random() < 0.3:
        df = df.rename(columns={"spend": "amount"})
    if random.random() < 0.2:
        df = df.rename(columns={"channel": "source"})
    return df


def generate_crm_leads(rows: int) -> pd.DataFrame:
    records = []
    sources = ["organic", "paid_search", "referral", "direct", "email", "social", "affiliate"]
    statuses = ["new", "contacted", "qualified", "proposal", "won", "lost"]

    for _ in range(rows):
        r = random.random()
        if r < 0.65:
            cid = random.choice(BASE_CAMPAIGN_IDS)
        elif r < 0.80:
            cid = random.choice(ALT_CAMPAIGN_IDS)
        elif r < 0.90:
            cid = introduce_typos(random.choice(TYPO_CAMPAIGN_IDS))
        elif r < 0.95:
            cid = str(random.randint(10000, 99999))
        else:
            cid = None

        lead_id = str(uuid.uuid4())
        if random.random() < 0.01:
            lead_id = "INVALID-UUID"

        src = random.choice(sources)
        if random.random() < 0.05:
            src = src.replace("_", "-")
        src = maybe_null(src, 0.04)

        status = random.choice(statuses)
        status = maybe_null(status, 0.03)

        created = datetime(2022, 1, 1) + timedelta(
            seconds=random.randint(0, int((datetime.now() - datetime(2022, 1, 1)).total_seconds()))
        )
        created = maybe_null(created, 0.02)
        if created and random.random() < 0.08:
            created = created.strftime("%m/%d/%Y %H:%M:%S")
        elif created and random.random() < 0.05:
            created = created.strftime("%Y-%m-%d")
        elif created:
            created = created.isoformat()

        records.append({"campaign_id": cid, "lead_id": lead_id, "source": src, "status": status, "created_at": created})

    dup_count = int(rows * 0.03)
    records.extend(random.choices(records, k=dup_count))

    near_dup_count = int(rows * 0.01)
    for _ in range(near_dup_count):
        base = random.choice(records)
        records.append({
            "campaign_id": base["campaign_id"],
            "lead_id": base["lead_id"],
            "source": base["source"],
            "status": random.choice([s for s in statuses if s != base["status"]]),
            "created_at": base["created_at"],
        })

    random.shuffle(records)
    df = pd.DataFrame(records)
    if random.random() < 0.25:
        df = df.rename(columns={"source": "channel"})
    if random.random() < 0.2:
        df = df.rename(columns={"status": "lead_status"})
    if random.random() < 0.15:
        df = df.rename(columns={"created_at": "created_date"})
    return df


def main():
    print(f"Generating {NUM_ROWS} rows of ad spend data...")
    ad_df = generate_ad_spend(NUM_ROWS)
    ad_path = LANDING_DIR / "ad_spend.csv"
    ad_df.to_csv(ad_path, index=False)
    print(f"  -> {len(ad_df)} rows written to {ad_path}")
    print(f"  -> Columns: {list(ad_df.columns)}")
    print(f"  -> Null counts:\n{ad_df.isnull().sum()}")

    print(f"\nGenerating {NUM_ROWS} rows of CRM leads data...")
    crm_df = generate_crm_leads(NUM_ROWS)
    crm_path = LANDING_DIR / "crm_leads.json"
    crm_df.to_json(crm_path, orient="records", lines=True)
    print(f"  -> {len(crm_df)} rows written to {crm_path}")
    print(f"  -> Columns: {list(crm_df.columns)}")
    print(f"  -> Null counts:\n{crm_df.isnull().sum()}")

    print("\nDone.")


if __name__ == "__main__":
    main()
