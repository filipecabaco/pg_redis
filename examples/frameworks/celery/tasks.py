# The Celery app: Redis is both the broker (kombu's redis transport) and the
# result backend. The workers and main.py import it.
import os
import time

import redis
from celery import Celery
from kombu import Queue

URL = os.environ["REDIS_URL"]

# How long an unacknowledged message stays with a worker before the transport
# hands it to another one. Short, so the killed-worker check is quick; every
# countdown and ETA in the scenario stays under it, as Celery's docs require.
VISIBILITY_TIMEOUT = 8

app = Celery("fw", broker=URL, backend=URL)
app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    result_expires=600,
    result_extended=True,
    task_track_started=True,
    task_send_sent_event=True,
    worker_send_task_events=True,
    worker_prefetch_multiplier=1,
    broker_connection_retry_on_startup=True,
    broker_transport_options={
        "visibility_timeout": VISIBILITY_TIMEOUT,
        # Sweep for abandoned messages every second rather than every 100.
        "unacked_restore_interval": 1,
        "unacked_restore_throttle": 1,
        # One list per priority 0..9; on Redis 0 is served first.
        "priority_steps": list(range(10)),
    },
    task_queues=[
        Queue("default"),
        Queue("high"),
        Queue("low"),
        Queue("crash"),
        Queue("prio"),
        Queue("parked"),
    ],
    task_default_queue="default",
    task_routes={
        "tasks.mul": {"queue": "high"},
        "tasks.crashy": {"queue": "crash"},
    },
)

r = redis.Redis.from_url(URL, decode_responses=True)


@app.task
def add(x, y):
    return x + y


@app.task
def mul(x, y):
    return x * y


@app.task
def tsum(numbers):
    return sum(numbers)


@app.task
def boom():
    raise ValueError("boom")


@app.task(bind=True)
def whoami(self):
    return {"queue": self.request.delivery_info.get("routing_key"), "hostname": self.request.hostname}


@app.task(bind=True)
def flaky(self, key, fails):
    """Fails `fails` times, retrying a second later each time."""
    n = r.incr(key)
    if n <= fails:
        raise self.retry(countdown=1, max_retries=5, exc=RuntimeError(f"attempt {n}"))
    return n


@app.task(bind=True)
def always_fails(self, key):
    r.incr(key)
    raise self.retry(countdown=0.5, max_retries=2, exc=ValueError("still failing"))


@app.task
def stamp():
    return time.time()


@app.task
def sleeper(seconds):
    time.sleep(seconds)
    return seconds


@app.task(acks_late=True)
def crashy(key):
    """Acknowledged only once it returns: the first attempt hangs until its
    worker is killed, the redelivered one returns at once."""
    n = r.incr(key)
    if n == 1:
        time.sleep(300)
    return n


@app.task
def record(key, label):
    r.rpush(key, label)
    return label
