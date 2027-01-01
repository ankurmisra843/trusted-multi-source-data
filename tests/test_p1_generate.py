import importlib.util
import sys
from datetime import date
from pathlib import Path

import pandas as pd


def load_generator(monkeypatch):
    monkeypatch.delitem(sys.modules, "common", raising=False)
    path = Path(__file__).parents[1] / "jobs" / "p1_generate.py"
    spec = importlib.util.spec_from_file_location("p1_generate", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_random_date_and_null_helpers(monkeypatch):
    module = load_generator(monkeypatch)
    assert module.random_date(date(2024, 1, 1), date(2024, 1, 1)) == date(2024, 1, 1)
    monkeypatch.setattr(module.random, "random", lambda: 0.0)
    assert module.maybe_null("x", 0.05) is None
    monkeypatch.setattr(module.random, "random", lambda: 0.99)
    assert module.maybe_null("x", 0.05) == "x"


def test_generate_ad_spend_and_crm_leads(monkeypatch):
    module = load_generator(monkeypatch)
    ad = module.generate_ad_spend(20)
    crm = module.generate_crm_leads(20)
    assert len(ad) >= 20
    assert len(crm) >= 20
    assert set(ad.columns).intersection({"campaign_id", "date", "spend", "amount"})
    assert set(crm.columns).intersection(
        {"campaign_id", "lead_id", "source", "channel", "status", "lead_status"}
    )


def test_main_writes_both_landing_files(monkeypatch, tmp_path):
    module = load_generator(monkeypatch)
    module.LANDING_DIR = tmp_path
    monkeypatch.setattr(module, "generate_ad_spend", lambda rows: pd.DataFrame(
        [{"campaign_id": "CAMP-0001", "date": "2024-01-01", "spend": 1}]
    ))
    monkeypatch.setattr(module, "generate_crm_leads", lambda rows: pd.DataFrame(
        [{"campaign_id": "CAMP-0001", "lead_id": "1", "status": "new"}]
    ))
    module.main()
    assert (tmp_path / "ad_spend.csv").exists()
    assert (tmp_path / "crm_leads.json").exists()
