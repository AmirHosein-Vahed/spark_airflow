from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError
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
        # POST triggers the same Spark job that we run manually.
        request = Request(f"{SPARK_CLIENT}/run", data=b"", method="POST")
        try:
            with urlopen(request, timeout=210) as response:
                print(response.read().decode())
        except HTTPError as exc:
            print(exc.read().decode())
            raise

    @task
    def finish():
        print("Distributed Spark lesson completed successfully")

    check_spark_client() >> run_spark() >> finish()
