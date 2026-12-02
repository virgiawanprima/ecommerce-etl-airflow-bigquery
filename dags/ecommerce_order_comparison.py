"""Run the same order-level experiment for Olist and BakiTacos."""
import logging
import os
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

import pandas as pd
from airflow.sdk import Param, dag, get_current_context, task
from pendulum import datetime

from src.utils.order_comparison import SCENARIOS, SOURCE_FILES, normalize_orders, prepare_scenario, validate_orders


logger = logging.getLogger(__name__)
DATA_DIR = Path("/opt/airflow/data")


@dag(
    dag_id="ecommerce_order_comparison",
    schedule=None,
    start_date=datetime(2026, 11, 26, tz="Asia/Makassar"),
    catchup=False,
    max_active_runs=1,
    params={
        "source": Param("olist", enum=list(SOURCE_FILES)),
        "scenario": Param("observed", enum=list(SCENARIOS)),
    },
    tags=["skripsi", "comparison"],
)
def ecommerce_order_comparison():
    @task
    def extract():
        context = get_current_context()
        source = context["params"]["source"]
        scenario = context["params"]["scenario"]
        run_key = sha256(context["run_id"].encode()).hexdigest()[:20]
        workspace = DATA_DIR / "processed" / "order_comparison" / run_key
        workspace.mkdir(parents=True, exist_ok=True)
        for alias, (filename, separator, _) in SOURCE_FILES[source].items():
            frame = pd.read_csv(DATA_DIR / "raw" / filename, sep=separator, dtype="string", keep_default_na=False)
            path = workspace / f"{alias}.parquet"
            frame.to_parquet(path, index=False)
            logger.info("Extract %s/%s: %s rows, %s columns -> %s", source, filename, len(frame), len(frame.columns), path)
        return {"workspace": str(workspace), "source": source, "scenario": scenario}

    @task
    def validate_schema(run):
        for alias, (_, _, expected) in SOURCE_FILES[run["source"]].items():
            cols = set(pd.read_parquet(Path(run["workspace"]) / f"{alias}.parquet").columns)
            missing = sorted(expected - cols)
            if missing:
                raise ValueError(f"{alias}: required fields missing: {missing}")
            logger.info("Validate schema %s: required fields present: %s", alias, sorted(expected))
        return run

    @task
    def transform(run):
        workspace = Path(run["workspace"])
        inputs = {alias: pd.read_parquet(workspace / f"{alias}.parquet") for alias in SOURCE_FILES[run["source"]]}
        orders = normalize_orders(run["source"], inputs)
        experiment, injected = prepare_scenario(orders, run["scenario"])
        if experiment.empty:
            raise ValueError("The experiment input contains no rows.")
        path = workspace / "fact_orders.parquet"
        experiment.to_parquet(path, index=False)
        logger.info("Transform %s: %s source orders, %s selected, %s omitted, %s injected -> %s",
                    run["scenario"], len(orders), len(experiment), len(orders) - len(experiment), injected, path)
        return run

    @task
    def qdc_validation(run):
        workspace = Path(run["workspace"])
        orders = pd.read_parquet(workspace / "fact_orders.parquet")
        if run["scenario"] == "without_qdc":
            logger.info("QDC bypassed for control: %s rows", len(orders))
            orders.to_parquet(workspace / "eligible.parquet", index=False)
            return run

        passed, failed, result = validate_orders(orders, run["source"])
        passed.to_parquet(workspace / "eligible.parquet", index=False)
        failed.to_csv(workspace / "rejected.csv", index=False)
        logger.info("QDC %s: %s; reject evidence: %s", run["scenario"], result.failure_reasons, workspace / "rejected.csv")
        if result.triggers_fail_fast:
            raise ValueError(f"QDC failure exceeds 5%: {result.summary()}")
        return run

    @task
    def load(run):
        from google.api_core.exceptions import Conflict
        from google.cloud import bigquery

        source, scenario = run["source"], run["scenario"]
        dataset_id = f"skripsi_compare_{source}"
        if dataset_id.casefold() == os.environ.get("BIGQUERY_DATASET", "").strip().casefold():
            raise ValueError("Comparison target overlaps the main pipeline dataset.")
        client = bigquery.Client(project=os.environ["GCP_PROJECT_ID"], location=os.environ["BIGQUERY_LOCATION"])
        target = f"{client.project}.{dataset_id}"
        dataset = bigquery.Dataset(target)
        dataset.location = client.location
        dataset.default_table_expiration_ms = 60 * 24 * 60 * 60 * 1000
        client.create_dataset(dataset, exists_ok=True)

        fact = "fact_orders_incremental" if scenario in {"incremental_seed", "incremental"} else f"fact_orders_{scenario}"
        table = f"{target}.{fact}"
        orders = pd.read_parquet(Path(run["workspace"]) / "eligible.parquet")
        orders["order_at"] = pd.to_datetime(orders["order_at"], format="ISO8601").dt.date
        orders["paid_amount"] = orders["paid_amount"].map(lambda value: Decimal(value) if pd.notna(value) else None)
        mode = bigquery.WriteDisposition.WRITE_TRUNCATE
        if scenario == "incremental":
            wm = next(iter(client.query(f"SELECT MAX(order_at) AS wm FROM `{table}`").result())).wm
            if wm is None:
                raise ValueError("Run incremental_seed before incremental.")
            orders = orders.loc[orders["order_at"].gt(wm)]
            logger.info("Incremental %s: watermark=%s, rows after watermark=%s", source, wm, len(orders))
            mode = bigquery.WriteDisposition.WRITE_APPEND

        job_id = f"skripsi_compare_{Path(run['workspace']).name}"
        if not orders.empty:
            config = bigquery.LoadJobConfig(write_disposition=mode, schema=[
                bigquery.SchemaField("order_id", "STRING", mode="REQUIRED"),
                bigquery.SchemaField("order_at", "DATE", mode="REQUIRED"),
                bigquery.SchemaField("order_status", "STRING", mode="REQUIRED"),
                bigquery.SchemaField("paid_amount", "NUMERIC"),
                bigquery.SchemaField("currency", "STRING", mode="REQUIRED"),
            ])
            try:
                job = client.load_table_from_dataframe(orders, table, job_id=job_id, job_config=config)
            except Conflict:
                job = client.get_job(job_id, location=client.location)
            job.result()
            logger.info("BigQuery job %s: %s rows, mode=%s", job.job_id, job.output_rows, mode)
        else:
            logger.info("No new rows for %s", table)
        result = client.get_table(table)
        logger.info("Load %s: input=%s, warehouse total=%s", table, len(orders), result.num_rows)

    load(qdc_validation(transform(validate_schema(extract()))))


comparison_dag = ecommerce_order_comparison()
