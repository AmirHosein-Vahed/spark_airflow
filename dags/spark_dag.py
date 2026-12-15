import json
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from airflow.sdk import DAG, task

SPARK_CLIENT = "http://spark-client:8090"

with DAG(
    dag_id="minimal_spark_lesson",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
) as dag:

    @task(retries=1, retry_delay=timedelta(seconds=15))
    def check_spark_client():
        with urlopen(f"{SPARK_CLIENT}/health", timeout=5) as response:
            print(response.read().decode())

    @task(retries=0)
    def run_spark():
        request = Request(
            f"{SPARK_CLIENT}/run",
            data=b"",
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urlopen(request, timeout=210) as response:
                payload = json.loads(response.read().decode())
        except HTTPError as exc:
            print(exc.read().decode())
            raise
        print(json.dumps(payload, indent=2))
        if not payload.get("ok"):
            raise RuntimeError(
                f"Spark job failed with exit code {payload.get('exit_code')}"
            )
        return payload["run_id"]

    @task(retries=1, retry_delay=timedelta(seconds=5))
    def verify_output(spark_run_id):
        query = urlencode({"run_id": spark_run_id})
        request = Request(
            f"{SPARK_CLIENT}/output-status?{query}",
            method="GET",
        )
        try:
            with urlopen(request, timeout=10) as response:
                payload = json.loads(response.read().decode())
        except HTTPError as exc:
            print(exc.read().decode())
            raise
        print(json.dumps(payload, indent=2))
        if not payload.get("ready"):
            raise ValueError(
                f"Spark outputs are not ready: {payload.get('errors')}"
            )
        manifest_run_id = (payload.get("manifest") or {}).get("run_id")
        if manifest_run_id != spark_run_id:
            raise ValueError(
                f"Output run_id {manifest_run_id!r} does not match {spark_run_id!r}"
            )
        print(
            "Verified Spark outputs for run",
            spark_run_id,
            "with",
            payload["manifest"]["row_count"],
            "rows across",
            payload["manifest"]["window_count"],
            "windows",
        )

    @task
    def finish():
        print("Distributed Spark lesson completed successfully")

    run_task = run_spark()
    verify_task = verify_output(run_task)
    check_spark_client() >> run_task >> verify_task >> finish()
