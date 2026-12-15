from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
import subprocess

COMMAND = [
    "/opt/spark/bin/spark-submit",
    "--master", "spark://spark-master:7077",
    "--deploy-mode", "client",
    "--conf", "spark.driver.host=spark-client",
    "--conf", "spark.driver.bindAddress=0.0.0.0",
    "--executor-cores", "1",
    "--executor-memory", "1g",
    "--total-executor-cores", "2",
    "/opt/course/jobs/spark_job.py",
]
BUSY = Lock()


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, message):
        data = message.encode("utf-8", errors="replace")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health":
            self.reply(200, "Spark submit service is ready")
        else:
            self.reply(404, "Unknown endpoint")

    def do_POST(self):
        if self.path != "/run":
            return self.reply(404, "Unknown endpoint")
        if not BUSY.acquire(blocking=False):
            return self.reply(409, "A submitted job is already running")
        try:
            result = subprocess.run(
                COMMAND, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, errors="replace", timeout=180,
            )
            self.reply(200 if result.returncode == 0 else 500, result.stdout)
        except subprocess.TimeoutExpired:
            self.reply(504, "Spark submission timed out after 180 seconds")
        except OSError as exc:
            self.reply(500, str(exc))
        finally:
            BUSY.release()


if __name__ == "__main__":
    print("Spark submit service listening on internal port 8090")
    ThreadingHTTPServer(("0.0.0.0", 8090), Handler).serve_forever()
