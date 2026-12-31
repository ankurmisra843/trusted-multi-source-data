import pandas as pd
import re

CAMP = re.compile(r"^CAMP-\d{4}$")
STATUSES = {"new", "contacted", "qualified", "proposal", "won", "lost"}


def norm(cid):
    if cid is None:
        return None
    cid = str(cid).strip()
    if cid.endswith("-ALT"):
        cid = cid[:-4]
    return cid if CAMP.match(cid) else None


def parse_date(s):
    if not s:
        return None
    s = str(s).strip()
    if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
        return s
    m = re.match(r"^(\d{2})/(\d{2})/(\d{4})$", s)
    if m:
        return f"{m.group(3)}-{m.group(2)}-{m.group(1)}"
    return None


def parse_spend(s):
    if s is None:
        return None
    try:
        v = float(str(s).strip())
    except ValueError:
        return None
    return v if v >= 0 else None


def parse_ts(s):
    if not s:
        return None
    s = str(s).strip()
    if re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$", s):
        return s
    if re.match(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$", s):
        return s.replace(" ", "T")
    m = re.match(r"^(\d{2})/(\d{2})/(\d{4}) (\d{2}):(\d{2}):(\d{2})$", s)
    if m:
        return f"{m.group(3)}-{m.group(1)}-{m.group(2)}T{m.group(4)}:{m.group(5)}:{m.group(6)}"
    return None


# ---------- AD SPEND ----------
ad = pd.read_csv("data/p1/landing/ad_spend.csv", dtype=str)
print("AD RAW shape", ad.shape)
ad["cid_norm"] = ad["campaign_id"].apply(norm)
ad["date_p"] = ad["date"].apply(parse_date)
ad["spend_p"] = ad["spend"].apply(parse_spend)

bad_cid = ad[ad["cid_norm"].isnull()]
bad_date = ad[ad["cid_norm"].notnull() & ad["date_p"].isnull()]
bad_spend = ad[ad["cid_norm"].notnull() & ad["date_p"].notnull() & ad["spend_p"].isnull()]
print("quarantine invalid_campaign_id:", len(bad_cid))
print("quarantine invalid_date:", len(bad_date))
print("quarantine invalid_spend:", len(bad_spend))
good = ad[ad["cid_norm"].notnull() & ad["date_p"].notnull() & ad["spend_p"].notnull()]
exact = good.drop_duplicates(subset=["cid_norm", "date_p", "spend_p"])
print("after exact dedup:", len(exact))
near = exact.drop_duplicates(subset=["cid_norm", "date_p"])
print("after near dedup (campaign+date):", len(near))

# ---------- CRM LEADS ----------
crm = pd.read_json("data/p1/landing/crm_leads.json", lines=True, orient="records")
crm = crm.astype(object).where(crm.notna(), None)
# normalize column drift like silver layer
if "created_date" in crm.columns and "created_at" not in crm.columns:
    crm = crm.rename(columns={"created_date": "created_at"})
if "channel" in crm.columns and "source" not in crm.columns:
    crm = crm.rename(columns={"channel": "source"})
if "lead_status" in crm.columns and "status" not in crm.columns:
    crm = crm.rename(columns={"lead_status": "status"})
print("\nCRM RAW shape", crm.shape, "columns:", list(crm.columns))
crm["cid_norm"] = crm["campaign_id"].apply(norm)
crm["ts_p"] = crm["created_at"].apply(parse_ts)

bad_cid = crm[crm["cid_norm"].isnull()]
bad_lead = crm[crm["cid_norm"].notnull() & (crm["lead_id"].isnull() | (crm["lead_id"] == ""))]
bad_status = crm[crm["cid_norm"].notnull() & crm["lead_id"].notnull() & crm["status"].isnull()]
bad_statusval = crm[
    crm["cid_norm"].notnull()
    & crm["lead_id"].notnull()
    & crm["status"].notnull()
    & (~crm["status"].str.lower().isin(STATUSES))
]
bad_ts = crm[
    crm["cid_norm"].notnull()
    & crm["lead_id"].notnull()
    & crm["status"].notnull()
    & crm["status"].str.lower().isin(STATUSES)
    & crm["ts_p"].isnull()
]
print(
    "quarantine invalid_campaign_id:",
    len(bad_cid),
)
print(
    "quarantine missing_lead_id:",
    len(bad_lead),
)
print(
    "quarantine missing_status:",
    len(bad_status),
)
print(
    "quarantine invalid_status:",
    len(bad_statusval),
)
print(
    "quarantine invalid_created_at:",
    len(bad_ts),
)
good_crm = crm[
    crm["cid_norm"].notnull()
    & crm["lead_id"].notnull()
    & crm["status"].notnull()
    & crm["status"].str.lower().isin(STATUSES)
    & crm["ts_p"].notnull()
]
print("after validation:", len(good_crm))
exact_crm = good_crm.drop_duplicates(
    subset=["cid_norm", "lead_id", "source", "status", "ts_p"]
)
print("after exact dedup:", len(exact_crm))
near_crm = exact_crm.drop_duplicates(subset=["lead_id"])
print("after near dedup (lead_id):", len(near_crm))