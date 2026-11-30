"""Real PostgreSQL/Redis/prefork proof; only run on an isolated development DB.

Reproduce a Point lease held across warm shutdown, then resume the same request.
The synthetic request has no actor, so real validation must reject it before Point.
"""

import base64
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path

if os.environ.get("APP_ENV") != "development" or os.environ.get("POINT_WORKER_PROOF") != "1":
    raise SystemExit("Requires APP_ENV=development POINT_WORKER_PROOF=1 and isolated PostgreSQL/Redis")

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
import django

django.setup()

import redis
from django.conf import settings
from django.db import connection
from logistica.models import RutaEntrega
from logistica.services_carga_ruta import VIGENCIA_SYNC_CARGA_REPARTIDOR
from logistica.tasks import actualizar_carga_point_repartidor
from pos_bridge.models import PointSyncJob
from pos_bridge.services.point_account_session_lock import POINT_ACCOUNT_SESSION_LOCK_ID

assert connection.vendor == "postgresql"
broker = redis.Redis.from_url(settings.CELERY_BROKER_URL)
assert broker.ping()
folder = Path(tempfile.mkdtemp(prefix="point-proof-"))
print(f"Point worker proof evidence: {folder}", flush=True)
workers, logs = [], []
result = {"result": "FAIL", "worker_pids": [],
          "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()}


def wait_for(predicate, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.1)
    raise AssertionError("Point request did not requeue/resume promptly; inspect worker logs")


def start_worker(name):
    log = (folder / f"{name}.log").open("w")
    logs.append(log)
    worker = subprocess.Popen(
        [sys.executable, "-m", "celery", "-A", "config", "worker", "--pool=prefork",
         "--concurrency=1", "--prefetch-multiplier=1", "-Q", "logistica_point",
         "--without-gossip", "--without-mingle", "--without-heartbeat",
         "--hostname", f"{name}@%h", "--loglevel=INFO"],
        stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
    )
    workers.append(worker)
    result["worker_pids"].append(worker.pid)
    (folder / "result.json").write_text(json.dumps(result, indent=2))
    return worker


def stop(worker):
    if worker.poll() is None:
        worker.send_signal(signal.SIGTERM)
        worker.wait(timeout=15)
    assert worker.returncode == 0, "Worker did not complete clean warm shutdown"


held = False
try:
    route = RutaEntrega.objects.create(nombre="Synthetic Point warm-shutdown proof")
    job = PointSyncJob.objects.create(
        job_type="transfers", parameters={"mode": "logistica_carga_repartidor", "ruta_id": route.pk},
    )
    started, updated = job.started_at, job.updated_at
    expires = started + VIGENCIA_SYNC_CARGA_REPARTIDOR
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_lock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])
    held = True
    first = start_worker("point-proof-first")
    actualizar_carga_point_repartidor.apply_async(kwargs={"job_id": job.pk}, expires=expires)

    def deferred():
        job.refresh_from_db()
        return job.status == "PENDING" and job.updated_at > updated

    wait_for(deferred)
    mark = time.monotonic()
    stop(first)
    warm_seconds = round(time.monotonic() - mark, 3)
    job.refresh_from_db()
    assert job.status == "PENDING" and job.started_at == started and job.finished_at is None
    messages = [json.loads(message) for key in broker.scan_iter("logistica_point*")
                if broker.type(key) == b"list" for message in broker.lrange(key, 0, -1)]
    same_request = [message for message in messages
                    if json.loads(base64.b64decode(message["body"]))[1].get("job_id") == job.pk]
    assert same_request, "The same request must survive warm shutdown in the real broker"
    assert all(datetime.fromisoformat(message["headers"]["expires"]) == expires for message in same_request), (
        "Requeue must preserve the absolute deadline"
    )
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_unlock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])
    held = False
    second = start_worker("point-proof-second")

    def resumed():
        job.refresh_from_db()
        return job.status == "FAILED" and job.finished_at is not None

    wait_for(resumed)
    assert job.error_message == "La ruta ya no está disponible para actualizar la carga."
    assert job.started_at == started, "Resume must not extend request validity"
    stop(second)
    result.update(result="PASS", job_id=job.pk, warm_exit_seconds=warm_seconds,
                  same_request_restored=True, original_deadline_preserved=True,
                  resumed_and_context_guard_applied=True)
finally:
    if held:
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_unlock(%s)", [POINT_ACCOUNT_SESSION_LOCK_ID])
    for worker in workers:
        if worker.poll() is None:
            worker.send_signal(signal.SIGTERM)
            try:
                worker.wait(timeout=15)
            except subprocess.TimeoutExpired:
                os.killpg(worker.pid, signal.SIGKILL)
                worker.wait(timeout=10)
                result["forced_cleanup"] = True
    for log in logs:
        log.close()
    connection.close()
    result["all_workers_stopped"] = all(worker.poll() is not None for worker in workers)
    (folder / "result.json").write_text(json.dumps(result, indent=2))

assert not result.get("forced_cleanup"), "Proof required forced worker cleanup"
print(json.dumps(result), flush=True)
