import json
import os
import subprocess
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from urllib.parse import parse_qs, urlsplit

OUTPUT_ROOT = Path("/opt/course/output")
PARQUET_OUTPUT = OUTPUT_ROOT / "payment_window_summary"
CSV_OUTPUT = OUTPUT_ROOT / "payment_window_summary_csv"
JOB_PATH = "/opt/course/jobs/spark_job.py"
EVENT_LOG_DIR = "/opt/course/spark-events"
WINDOW_MINUTES = 5
EXPECTED_COLUMNS = [
    "window_start",
    "window_end",
    "payment_currency",
    "payment_format",
    "transaction_count",
    "total_amount_paid",
    "transaction_share",
    "amount_share",
]

DEFAULT_PARTITIONS = int(os.getenv("SPARK_PARTITIONS", "4"))
DEFAULT_TOTAL_CORES = int(os.getenv("SPARK_TOTAL_CORES", "3"))
BUSY = Lock()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def read_int_query(query, name, default, low, high):
    values = query.get(name)
    if not values:
        return default
    try:
        value = int(values[0])
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if not low <= value <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return value


def build_command(partitions, total_cores, run_id):
    return [
        "/opt/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077",
        "--deploy-mode", "client",
        "--conf", "spark.driver.host=spark-client",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.sql.session.timeZone=UTC",
        "--conf", "spark.eventLog.enabled=true",
        "--conf", f"spark.eventLog.dir={EVENT_LOG_DIR}",
        "--executor-cores", "1",
        "--executor-memory", "1g",
        "--total-executor-cores", str(total_cores),
        JOB_PATH,
        "--partitions", str(partitions),
        "--run-id", run_id,
    ]


def inspect_files(path, pattern):
    data_files = [
        item for item in path.rglob(pattern)
        if item.is_file() and not item.name.startswith(".")
    ]
    nonempty_files = [item for item in data_files if item.stat().st_size > 0]
    return {
        "path": str(path),
        "exists": path.is_dir(),
        "success_marker": (path / "_SUCCESS").is_file(),
        "temporary_path": (path / "_temporary").exists(),
        "data_files": len(data_files),
        "nonempty_data_files": len(nonempty_files),
        "data_bytes": sum(item.stat().st_size for item in nonempty_files),
    }


def build_output_status(requested_run_id=None):
    errors = []
    parquet_info = inspect_files(PARQUET_OUTPUT, "*.parquet")
    csv_info = inspect_files(CSV_OUTPUT, "*.csv")

    for name, info in (("parquet", parquet_info), ("csv", csv_info)):
        if not info["exists"]:
            errors.append(f"{name} output directory is missing")
            continue
        if not info["success_marker"]:
            errors.append(f"{name} output is missing _SUCCESS")
        if info["temporary_path"]:
            errors.append(f"{name} output still has a _temporary directory")
        if info["nonempty_data_files"] == 0:
            errors.append(f"{name} output has no non-empty data files")

    manifest = None
    manifest_path = PARQUET_OUTPUT / "_manifest.json"
    if not manifest_path.is_file():
        errors.append("parquet output is missing _manifest.json")
    else:
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"manifest cannot be read: {exc}")
        else:
            if not isinstance(manifest, dict):
                errors.append("manifest must be a JSON object")
            else:
                if manifest.get("window_minutes") != WINDOW_MINUTES:
                    errors.append("manifest has an unexpected window_minutes value")
                if manifest.get("columns") != EXPECTED_COLUMNS:
                    errors.append("manifest columns do not match expected output columns")
                if not isinstance(manifest.get("row_count"), int) or manifest["row_count"] <= 0:
                    errors.append("manifest row_count must be a positive integer")
                if not isinstance(manifest.get("window_count"), int) or manifest["window_count"] <= 0:
                    errors.append("manifest window_count must be a positive integer")
                if not isinstance(manifest.get("partitions"), int) or manifest["partitions"] <= 0:
                    errors.append("manifest partitions must be a positive integer")
                if not isinstance(manifest.get("run_id"), str) or not manifest["run_id"]:
                    errors.append("manifest run_id is missing")
                if requested_run_id and manifest.get("run_id") != requested_run_id:
                    errors.append(
                        f"manifest run_id {manifest.get('run_id')!r} does not match requested run_id {requested_run_id!r}"
                    )

    return {
        "ready": not errors,
        "checked_at": utc_now(),
        "requested_run_id": requested_run_id,
        "errors": errors,
        "outputs": {
            "parquet": parquet_info,
            "csv": csv_info,
        },
        "manifest": manifest,
    }


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, message, content_type="text/plain; charset=utf-8"):
        data = message.encode("utf-8", errors="replace")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def reply_json(self, status, payload):
        self.reply(
            status,
            json.dumps(payload, indent=2) + "\n",
            content_type="application/json; charset=utf-8",
        )

    def do_GET(self):
        parsed = urlsplit(self.path)
        if parsed.path == "/health":
            return self.reply(200, "Spark submit service is ready")
        if parsed.path != "/output-status":
            return self.reply(404, "Unknown endpoint")
        if BUSY.locked():
            return self.reply_json(
                409,
                {"ready": False, "error": "A submitted job is already running"},
            )
        query = parse_qs(parsed.query)
        requested_run_id = query.get("run_id", [None])[0] or None
        status = build_output_status(requested_run_id=requested_run_id)
        return self.reply_json(200 if status["ready"] else 503, status)

    def do_POST(self):
        parsed = urlsplit(self.path)
        if parsed.path != "/run":
            return self.reply(404, "Unknown endpoint")
        try:
            query = parse_qs(parsed.query)
            partitions = read_int_query(
                query, "partitions", DEFAULT_PARTITIONS, 1, 64
            )
            total_cores = read_int_query(
                query, "total_cores", DEFAULT_TOTAL_CORES, 1, 32
            )
        except ValueError as exc:
            return self.reply_json(400, {"ok": False, "error": str(exc)})

        if not BUSY.acquire(blocking=False):
            return self.reply_json(
                409, {"ok": False, "error": "A submitted job is already running"}
            )

        run_id = f"run-{uuid.uuid4().hex[:12]}"
        command = build_command(partitions, total_cores, run_id)
        try:
            result = subprocess.run(
                command,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                errors="replace",
                timeout=180,
            )
            payload = {
                "ok": result.returncode == 0,
                "run_id": run_id,
                "partitions": partitions,
                "total_executor_cores": total_cores,
                "exit_code": result.returncode,
                "log": result.stdout,
            }
            self.reply_json(200 if result.returncode == 0 else 500, payload)
        except subprocess.TimeoutExpired as exc:
            output = exc.stdout or ""
            if isinstance(output, bytes):
                output = output.decode("utf-8", errors="replace")
            self.reply_json(
                504,
                {
                    "ok": False,
                    "run_id": run_id,
                    "partitions": partitions,
                    "total_executor_cores": total_cores,
                    "error": "Spark submission timed out after 180 seconds",
                    "log": output,
                },
            )
        except OSError as exc:
            self.reply_json(500, {"ok": False, "run_id": run_id, "error": str(exc)})
        finally:
            BUSY.release()


if __name__ == "__main__":
    print("Spark submit service listening on internal port 8090")
    ThreadingHTTPServer(("0.0.0.0", 8090), Handler).serve_forever()
