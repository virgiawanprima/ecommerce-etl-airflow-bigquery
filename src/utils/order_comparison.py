"""Normalize and validate independently sourced order-level records."""
from random import Random

import numpy as np
import pandas as pd

from src.utils.qdc import run_qdc


SOURCE_FILES = {
    "olist": {
        "orders": ("olist_orders_dataset.csv", ",", {
            "order_id", "order_purchase_timestamp", "order_status",
        }),
        "payments": ("olist_order_payments_dataset.csv", ",", {
            "order_id", "payment_value",
        }),
    },
    "bakitacos": {
        "orders": ("bakitacos_kaggle_v6_orders.csv", ";", {
            "order_id", "Waktu Pesanan Dibuat", "Status Pesanan", "Total Pembayaran",
        }),
    },
}
SCENARIOS = ("observed", "dated", "without_qdc", "noise_2", "noise_8", "incremental_seed", "incremental")


def normalize_orders(source, inputs):
    orders = inputs["orders"]
    if source == "olist":
        payments = inputs["payments"]
        amounts = pd.to_numeric(payments["payment_value"], errors="coerce")
        totals = amounts.groupby(payments["order_id"]).sum(min_count=1)
        paid_amount = orders["order_id"].map(totals).round(2).astype("string")
        order_time = orders["order_purchase_timestamp"]
        status = orders["order_status"]
    else:
        paid_amount = orders["Total Pembayaran"]
        order_time = orders["Waktu Pesanan Dibuat"]
        status = orders["Status Pesanan"]

    return pd.DataFrame({
        "order_id": orders["order_id"].str.strip().replace("", pd.NA),
        "order_at": order_time.str.strip().replace("", pd.NA),
        "order_status": status.str.strip().replace("", pd.NA),
        "paid_amount": paid_amount.str.strip().replace("", pd.NA),
        "currency": "BRL" if source == "olist" else "IDR",
    })


def prepare_scenario(orders, scenario):
    if scenario == "observed":
        return orders, 0

    # Keep the observed batch intact and use a dated subset for controlled experiments.
    dates = pd.to_datetime(orders["order_at"], format="ISO8601", errors="coerce")
    dated = orders.loc[dates.notna()].reset_index(drop=True)
    if scenario == "incremental_seed":
        cutoff = dates.max().normalize() - pd.Timedelta(days=30)
        return orders.loc[dates.lt(cutoff)].reset_index(drop=True), 0
    if scenario not in {"noise_2", "noise_8"}:
        return dated, 0

    rate = int(scenario.split("_")[1])
    per_dimension = len(dated) * rate // 400
    indices = Random(42).sample(range(1, len(dated)), 4 * per_dimension)
    dated.loc[indices[:per_dimension], "order_status"] = pd.NA
    dated.loc[indices[per_dimension:2 * per_dimension], "order_id"] = dated.at[0, "order_id"]
    dated.loc[indices[2 * per_dimension:3 * per_dimension], "paid_amount"] = "invalid"
    dated.loc[indices[3 * per_dimension:], "paid_amount"] = "-1"
    return dated, len(indices)


def _nonnegative_amount(values):
    amounts = pd.to_numeric(values, errors="coerce")
    # QDC attributes empty and malformed values to completeness and consistency.
    return amounts.isna() | (np.isfinite(amounts) & amounts.ge(0))


def validate_orders(orders, source):
    return run_qdc(
        orders, f"{source}_fact_orders",
        required_cols=["order_id", "order_at", "order_status"],
        key_cols=["order_id"],
        expected_dtypes={"order_at": "datetime64[ns]", "paid_amount": "float64"},
        validity_rules={"paid_amount": _nonnegative_amount},
    )
