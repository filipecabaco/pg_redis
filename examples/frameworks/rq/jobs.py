# The functions the RQ workers run, and the callbacks they call. Workers
# import this module by name, so it lives next to main.py.
import os
import time

import redis
from rq import Retry, get_current_job

r = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)


def add(x, y):
    return x + y


def boom(message):
    raise ValueError(message)


def record(key, label):
    r.rpush(key, label)
    return label


def stamp():
    return time.time()


def span(key, seconds):
    """Records when it ran, to see which jobs overlapped."""
    start = time.time()
    time.sleep(seconds)
    r.rpush(key, f"{start}:{time.time()}")


def flaky(key, fails):
    n = r.incr(key)
    if n <= fails:
        raise RuntimeError(f"attempt {n}")
    return n


def asks_retry(key):
    """Returns a Retry, rather than raising, on its first run."""
    n = r.incr(key)
    return Retry(max=1) if n == 1 else n


def until_flag(key):
    if r.get(key) != "go":
        raise RuntimeError("flag not set")
    return "went"


def progress(steps):
    job = get_current_job()
    for i in range(steps):
        job.meta["progress"] = i + 1
        job.save_meta()
    return steps


def sleeper(key, seconds):
    r.set(key, "running")
    time.sleep(seconds)
    return seconds


def hang(key):
    """The first attempt hangs until its worker is killed; a later one returns."""
    n = r.incr(key)
    if n == 1:
        time.sleep(600)
    return n


def on_success(job, connection, result, *args, **kwargs):
    connection.rpush(f"cb:{job.id}", f"success:{result}")


def on_failure(job, connection, typ, value, tb):
    connection.rpush(f"cb:{job.id}", f"failure:{typ.__name__}")


def on_stopped(job, connection):
    connection.rpush(f"cb:{job.id}", "stopped")
