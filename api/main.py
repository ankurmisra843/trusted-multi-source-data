from pathlib import Path

from deltalake import DeltaTable
from fastapi import FastAPI, HTTPException

app = FastAPI(title="Portfolio API")
GOLD = Path("/data/gold/order_totals")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/order-totals")
def order_totals():
    if not (GOLD / "_delta_log").exists():
        raise HTTPException(404, "No data yet. Run the smoke_test DAG.")
    return DeltaTable(str(GOLD)).to_pyarrow_table().to_pylist()
