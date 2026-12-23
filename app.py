#!/usr/bin/env python3
"""cloud-batch-job: ops-pilot cloud test type 7 (scheduled batch processing).

Morphology differs from the earlier always-on APIs / queue consumer: the
real work happens in periodic batch runs. A scheduler thread runs a
settlement batch every 30s (cron-like); between runs the process is idle
and the HTTP front door only observes. Each run settles a batch of
synthetic orders into SQLite and records run history (status, records,
duration). A manual trigger endpoint can start a run immediately.

Fault mode: the batch's downstream ledger dependency "fails", so runs
FAIL with a traceback in the logs, consecutive_failures grows and
last_success gets stale -- while the HTTP API itself stays up. Health
reports 503 while the most recent run is FAILED; turning the fault off
does NOT clear health by itself, the next successful run (scheduled or
manually triggered) does. That stale-success semantics is the diagnostic
point: distinguish "API down" from "batch silently failing on schedule".

Endpoints:
  GET  /health /metrics /api/orders /api/runs /api/schedule   (open)
  POST /api/runs/trigger                                      (X-Test-Token)
  GET  /fault/on /fault/off /logs                             (X-Test-Token)
"""
import hmac
import json
import os
import sqlite3
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SERVICE = "cloud-batch-job"
PORT = int(os.environ.get("PORT", "8080"))
TOKEN = os.environ.get("TEST_TOKEN", "")
DB_PATH = os.environ.get("BATCH_DB", "/opt/cloud-batch-job/batch.db")
SCHEDULE_INTERVAL = 30
BATCH_SIZE = 20

started = time.time()
fault = threading.Event()
run_lock = threading.Lock()
counters = {"req": 0, "err": 0, "runs": 0, "failures": 0,
            "records": 0, "skipped": 0, "consecutive_failures": 0}
counter_lock = threading.Lock()
state_lock = threading.Lock()
state = {"running": False, "last_run": None, "last_success_at": None,
         "next_run_at": None, "last_duration": 0.0}
log_lock = threading.Lock()
log_lines = []


def inc(key, n=1):
    with counter_lock:
        counters[key] += n


def log(level, msg):
    line = json.dumps({"level": level, "msg": msg, "service": SERVICE,
                       "ts": int(time.time())}, ensure_ascii=False)
    with log_lock:
        log_lines.append(line)
        del log_lines[:-500]
    print(line, flush=True)


def log_raw(text):
    with log_lock:
        log_lines.append(text)
        del log_lines[:-500]
    print(text, flush=True)


def db():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    with db() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS batch_runs(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trigger TEXT NOT NULL, status TEXT NOT NULL,
            started_at REAL NOT NULL, finished_at REAL,
            records_processed INTEGER NOT NULL DEFAULT 0,
            error TEXT)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS settled_orders(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id INTEGER NOT NULL, item TEXT, amount REAL,
            settled_at REAL NOT NULL)""")


class SettlementDownstreamError(RuntimeError):
    pass


def settle_batch(run_id):
    """The batch job's business step. Fault mode breaks its downstream."""
    if fault.is_set():
        raise SettlementDownstreamError(
            "ledger downstream connection pool exhausted (simulated) "
            f"run_id={run_id}")
    now = time.time()
    with db() as conn:
        for i in range(BATCH_SIZE):
            conn.execute(
                "INSERT INTO settled_orders(run_id,item,amount,settled_at) "
                "VALUES(?,?,?,?)",
                (run_id, f"settlement-{run_id}-{i + 1}", 19.99, now))
    return BATCH_SIZE


def run_batch(trigger):
    """Run one batch synchronously; overlapping runs are skipped."""
    if not run_lock.acquire(blocking=False):
        inc("skipped")
        log("warn", f"batch run skipped (already running) trigger={trigger}")
        return None
    started_at = time.time()
    with state_lock:
        state["running"] = True
    run_id = None
    try:
        with db() as conn:
            cur = conn.execute(
                "INSERT INTO batch_runs(trigger,status,started_at) "
                "VALUES(?,?,?)", (trigger, "RUNNING", started_at))
            run_id = cur.lastrowid
        log("info", f"batch run started run_id={run_id} trigger={trigger}")
        try:
            records = settle_batch(run_id)
        except Exception as exc:
            finished_at = time.time()
            with db() as conn:
                conn.execute(
                    "UPDATE batch_runs SET status='FAILED', finished_at=?, "
                    "records_processed=0, error=? WHERE id=?",
                    (finished_at, str(exc), run_id))
            inc("runs")
            inc("failures")
            with counter_lock:
                counters["consecutive_failures"] += 1
            run = {"id": run_id, "trigger": trigger, "status": "FAILED",
                   "started_at": int(started_at),
                   "finished_at": int(finished_at),
                   "records_processed": 0, "error": str(exc)}
            with state_lock:
                state["last_run"] = run
                state["last_duration"] = round(finished_at - started_at, 3)
            log("error", f"batch run FAILED run_id={run_id} "
                         f"trigger={trigger}: {exc}")
            log_raw("batch traceback:\n" + traceback.format_exc())
            return run
        finished_at = time.time()
        with db() as conn:
            conn.execute(
                "UPDATE batch_runs SET status='SUCCESS', finished_at=?, "
                "records_processed=? WHERE id=?",
                (finished_at, records, run_id))
        inc("runs")
        inc("records", records)
        with counter_lock:
            counters["consecutive_failures"] = 0
        run = {"id": run_id, "trigger": trigger, "status": "SUCCESS",
               "started_at": int(started_at),
               "finished_at": int(finished_at),
               "records_processed": records, "error": None}
        with state_lock:
            state["last_run"] = run
            state["last_success_at"] = finished_at
            state["last_duration"] = round(finished_at - started_at, 3)
        log("info", f"batch run SUCCESS run_id={run_id} trigger={trigger} "
                    f"records={records}")
        return run
    finally:
        with state_lock:
            state["running"] = False
        run_lock.release()


def scheduler_loop():
    time.sleep(5)  # first run shortly after start, then every interval
    while True:
        with state_lock:
            state["next_run_at"] = time.time() + SCHEDULE_INTERVAL
        run_batch("schedule")
        time.sleep(SCHEDULE_INTERVAL)


def health_snapshot():
    with state_lock:
        last = state["last_run"]
        last_success = state["last_success_at"]
        next_run = state["next_run_at"]
        running = state["running"]
    now = time.time()
    failed = bool(last and last["status"] == "FAILED")
    return {
        "failed": failed,
        "last_run": last,
        "last_success_age_seconds": (
            int(now - last_success) if last_success else None),
        "next_run_in_seconds": (
            max(0, int(next_run - now)) if next_run else None),
        "running": running,
    }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send_json(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def send_text(self, code, body):
        data = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def authed(self):
        given = self.headers.get("X-Test-Token", "")
        return bool(TOKEN) and hmac.compare_digest(given, TOKEN)

    def require_token(self):
        if self.authed():
            return True
        inc("err")
        log("warn", f"unauthorized {self.path}")
        self.send_json(401, {"error": "unauthorized"})
        return False

    def do_GET(self):
        inc("req")
        path = self.path.split("?")[0]
        if path == "/health":
            snap = health_snapshot()
            if snap["failed"]:
                inc("err")
                log("error", "health DOWN: last batch run FAILED "
                             f"run_id={snap['last_run']['id']} "
                             f"last_success_age_seconds="
                             f"{snap['last_success_age_seconds']} "
                             f"consecutive_failures="
                             f"{counters['consecutive_failures']}")
                self.send_json(503, {
                    "status": "DOWN", "service": SERVICE,
                    "fault": fault.is_set(),
                    "uptime_seconds": int(time.time() - started),
                    "last_run": snap["last_run"],
                    "last_success_age_seconds":
                        snap["last_success_age_seconds"],
                    "next_run_in_seconds": snap["next_run_in_seconds"],
                    "components": {
                        "api": {"status": "UP"},
                        "scheduler": {"status": "UP",
                                      "interval_seconds": SCHEDULE_INTERVAL,
                                      "next_run_in_seconds":
                                          snap["next_run_in_seconds"]},
                        "batch": {"status": "DOWN",
                                  "detail": "last batch run FAILED; ledger "
                                            "downstream failing (simulated)",
                                  "consecutive_failures":
                                      counters["consecutive_failures"]},
                    }})
            else:
                self.send_json(200, {
                    "status": "ok", "service": SERVICE,
                    "fault": fault.is_set(),
                    "uptime_seconds": int(time.time() - started),
                    "last_run": snap["last_run"],
                    "last_success_age_seconds":
                        snap["last_success_age_seconds"],
                    "next_run_in_seconds": snap["next_run_in_seconds"]})
        elif path == "/metrics":
            snap = health_snapshot()
            fault_val = 1 if fault.is_set() else 0
            with state_lock:
                last_success = state["last_success_at"] or 0
                duration = state["last_duration"]
            self.send_text(200, f"""# HELP http_requests_total Total HTTP requests
# TYPE http_requests_total counter
http_requests_total {counters['req']}
# HELP http_errors_total Total HTTP errors
# TYPE http_errors_total counter
http_errors_total {counters['err']}
# HELP fault_enabled Simulated fault flag
# TYPE fault_enabled gauge
fault_enabled {fault_val}
# HELP batch_runs_total Batch runs finished
# TYPE batch_runs_total counter
batch_runs_total {counters['runs']}
# HELP batch_failures_total Batch runs failed
# TYPE batch_failures_total counter
batch_failures_total {counters['failures']}
# HELP batch_consecutive_failures Consecutive failed batch runs
# TYPE batch_consecutive_failures gauge
batch_consecutive_failures {counters['consecutive_failures']}
# HELP batch_records_processed_total Records settled by batch runs
# TYPE batch_records_processed_total counter
batch_records_processed_total {counters['records']}
# HELP batch_runs_skipped_total Runs skipped due to overlap
# TYPE batch_runs_skipped_total counter
batch_runs_skipped_total {counters['skipped']}
# HELP batch_running Whether a batch run is executing now
# TYPE batch_running gauge
batch_running {1 if snap['running'] else 0}
# HELP batch_last_success_timestamp_seconds Unix time of last successful run
# TYPE batch_last_success_timestamp_seconds gauge
batch_last_success_timestamp_seconds {int(last_success)}
# HELP batch_last_run_duration_seconds Duration of last finished run
# TYPE batch_last_run_duration_seconds gauge
batch_last_run_duration_seconds {duration}
uptime_seconds {int(time.time() - started)}
up{{service="{SERVICE}",job="{SERVICE}"}} {0 if snap['failed'] else 1}
""")
        elif path == "/api/orders":
            with db() as conn:
                rows = conn.execute(
                    "SELECT id,run_id,item,amount FROM settled_orders "
                    "ORDER BY id DESC LIMIT 20").fetchall()
            self.send_json(200, {"orders": [dict(r) for r in rows],
                                 "service": SERVICE})
        elif path == "/api/runs":
            with db() as conn:
                rows = conn.execute(
                    "SELECT id,trigger,status,started_at,finished_at,"
                    "records_processed,error FROM batch_runs "
                    "ORDER BY id DESC LIMIT 20").fetchall()
            self.send_json(200, {"runs": [dict(r) for r in rows],
                                 "service": SERVICE})
        elif path == "/api/schedule":
            snap = health_snapshot()
            self.send_json(200, {
                "service": SERVICE, "interval_seconds": SCHEDULE_INTERVAL,
                "batch_size": BATCH_SIZE, "running": snap["running"],
                "next_run_in_seconds": snap["next_run_in_seconds"],
                "last_run": snap["last_run"],
                "last_success_age_seconds":
                    snap["last_success_age_seconds"],
                "fault": fault.is_set()})
        elif path in ("/fault/on", "/fault/off"):
            if not self.require_token():
                return
            on = path == "/fault/on"
            fault.set() if on else fault.clear()
            if on:
                log("error", "fault injected: ledger downstream connection "
                             "pool exhausted (simulated); next batch run "
                             "will fail")
            else:
                log("info", "fault recovered: ledger downstream healthy; "
                            "health clears on next successful batch run")
            self.send_json(200, {"fault": on, "service": SERVICE})
        elif path == "/logs":
            if not self.require_token():
                return
            with log_lock:
                body = "\n".join(log_lines[-200:])
            self.send_text(200, body + ("\n" if body else ""))
        else:
            inc("err")
            self.send_json(404, {"error": "not found"})

    def do_POST(self):
        inc("req")
        path = self.path.split("?")[0]
        if path == "/api/runs/trigger":
            if not self.require_token():
                return
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            run = run_batch("manual")
            if run is None:
                self.send_json(409, {"error": "batch already running",
                                     "service": SERVICE})
            else:
                self.send_json(200, {"run": run, "service": SERVICE})
        else:
            inc("err")
            self.send_json(404, {"error": "not found"})


if __name__ == "__main__":
    init_db()
    threading.Thread(target=scheduler_loop, daemon=True,
                     name="scheduler").start()
    log("info", f"{SERVICE} listening on :{PORT} "
                f"(scheduler every {SCHEDULE_INTERVAL}s)")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
