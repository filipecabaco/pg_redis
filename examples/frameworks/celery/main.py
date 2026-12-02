# Runs real `celery worker` processes against pg_redis and checks what Celery
# promises: routing to queues, results and their expiry, retries, countdowns
# and ETAs, expiry and revocation, groups, chords and chains, remote control
# and inspection, events, priorities, purging, and a worker killed with
# SIGKILL mid-task whose late-acknowledged task is redelivered after the
# visibility timeout. Exits non-zero if any check fails.
import os
import signal
import subprocess
import sys
import threading
import time
import uuid

from celery import chain, chord, group
from celery.result import AsyncResult, GroupResult

import tasks
from tasks import (VISIBILITY_TIMEOUT, add, always_fails, app, boom, crashy, flaky, mul, r, record, sleeper, stamp,
                   tsum, whoami)

failures = []


def check(name, ok, detail=""):
    print(f"  {'ok  ' if ok else 'FAIL'} {name}" + (f"  ({detail})" if detail and not ok else ""), flush=True)
    if not ok:
        failures.append(name)


def section(title):
    print(f"\n{title}", flush=True)


def wait_for(fn, timeout, interval=0.2):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(interval)
    return fn()


procs = {}


def worker(name, queues, concurrency):
    procs[name] = subprocess.Popen(
        ["celery", "-A", "tasks", "--quiet", "worker", "-n", f"{name}@fw", "-Q", queues, "-c", str(concurrency), "-E",
         # The failures the scenario causes on purpose would log tracebacks.
         "--loglevel=CRITICAL"],
        start_new_session=True,
    )
    return f"{name}@fw"


def pinged(names):
    replies = app.control.inspect(destination=names, timeout=1).ping() or {}
    return set(names) <= set(replies)


events = []
receiver = []


def capture_events():
    with app.connection_for_read() as conn:
        recv = app.events.Receiver(conn, handlers={"*": events.append})
        receiver.append(recv)
        recv.capture(limit=None, timeout=None, wakeup=True)


def events_for(task_id):
    return [e["type"] for e in events if e.get("uuid") == task_id]


def main():
    print(f"celery against {os.environ['REDIS_HOST']}:{os.environ['REDIS_PORT']} db {os.environ['REDIS_DB']}")

    threading.Thread(target=capture_events, daemon=True).start()
    w1 = worker("w1", "default,high,low", 4)
    w2 = worker("w2", "crash", 1)

    section("workers")
    check("two workers answer a broadcast ping", wait_for(lambda: pinged([w1, w2]), 30, 0.5))

    # A late-acknowledged task whose worker dies with SIGKILL: the message
    # stays in the transport's unacked hash until the visibility timeout,
    # then goes back on its queue for another worker. Started first, so the
    # other sections run while the timeout passes.
    section("worker killed mid-task (acks_late)")
    crash_key = f"crash:{uuid.uuid4()}"
    crash = crashy.delay(crash_key)
    started = wait_for(lambda: r.get(crash_key) == "1", 15)
    started_at = time.time()
    check("the task starts on w2", started)
    check("its message is held in the unacked hash", r.hlen("unacked") >= 1, r.hkeys("unacked"))
    os.killpg(procs["w2"].pid, signal.SIGKILL)
    procs["w2"].wait()
    check("w2 is gone", procs["w2"].returncode == -signal.SIGKILL, procs["w2"].returncode)

    # Priorities: queued while nobody consumes `prio`, then drained by a
    # single-process worker. On Redis each priority is its own list and 0 is
    # served first; equal priorities keep their order.
    prio_key = f"prio:{uuid.uuid4()}"
    for label, priority in [("a5", 5), ("b0", 0), ("c9", 9), ("d3", 3), ("e0", 0), ("f7", 7)]:
        record.apply_async(args=[prio_key, label], queue="prio", priority=priority)
    w3 = worker("w3", "crash,prio", 1)

    section("results")
    res = add.delay(2, 3)
    check("add(2, 3) returns 5", res.get(timeout=10) == 5)
    check("state is SUCCESS", res.state == "SUCCESS", res.state)
    meta_key = f"celery-task-meta-{res.id}"
    ttl = r.ttl(meta_key)
    check("the result is stored with result_expires as its TTL", 0 < ttl <= 600, ttl)
    fresh = AsyncResult(res.id, app=app)
    check("a fresh AsyncResult reads it back", fresh.result == 5 and fresh.successful())
    check("extended result keeps name and args", fresh.name == "tasks.add" and list(fresh.args) == [2, 3],
          (fresh.name, fresh.args))
    many = [add.delay(i, 1) for i in range(5)]
    check("five results fetched together", [m.get(timeout=10) for m in many] == [1, 2, 3, 4, 5])
    res.forget()
    check("forget() deletes the stored result", r.exists(meta_key) == 0)
    basic_id = many[0].id

    section("routing")
    check("whoami on `high` runs from `high`", whoami.apply_async(queue="high").get(timeout=10)["queue"] == "high")
    check("whoami on `low` runs from `low`", whoami.apply_async(queue="low").get(timeout=10)["queue"] == "low")
    check("task_routes sends mul to `high`", mul.delay(6, 7).get(timeout=10) == 42)
    check("default-queue tasks run on w1", whoami.delay().get(timeout=10)["hostname"] == w1)

    section("retries")
    key = f"flaky:{uuid.uuid4()}"
    t0 = time.time()
    res = flaky.delay(key, 2)
    check("a task failing twice succeeds on the third attempt", res.get(timeout=20) == 3)
    check("it waited the two one-second countdowns", time.time() - t0 >= 2, time.time() - t0)
    check("the result records two retries", AsyncResult(res.id, app=app).retries == 2,
          AsyncResult(res.id, app=app).retries)
    flaky_id = res.id
    key = f"fails:{uuid.uuid4()}"
    res = always_fails.delay(key)
    res.get(timeout=20, propagate=False)
    check("past max_retries the task is FAILURE", res.state == "FAILURE", res.state)
    check("with the task's exception", isinstance(res.result, ValueError), repr(res.result))
    check("after 1 + 2 attempts", r.get(key) == "3", r.get(key))
    check("the traceback is stored", "still failing" in (res.traceback or ""))
    failed_id = res.id

    section("countdown and ETA")
    t0 = time.time()
    res = stamp.apply_async(countdown=3)
    held = wait_for(lambda: any(
        s["request"]["id"] == res.id
        for replies in (app.control.inspect(destination=[w1], timeout=1).scheduled() or {}).values()
        for s in replies), 2.5)
    check("the worker holds the countdown task as scheduled", held)
    ran = res.get(timeout=15)
    check("a countdown=3 task runs no earlier than 3 s", ran - t0 >= 2.9, ran - t0)
    from datetime import datetime, timedelta, timezone
    eta = datetime.now(timezone.utc) + timedelta(seconds=2)
    ran = stamp.apply_async(eta=eta).get(timeout=15)
    check("an eta task runs no earlier than its eta", ran >= eta.timestamp() - 0.1, ran - eta.timestamp())
    res = add.apply_async((1, 1), countdown=3, expires=1)
    res.get(timeout=15, propagate=False)
    check("a task past its expires is REVOKED, not run", res.state == "REVOKED", res.state)

    section("revoke")
    res = add.apply_async((1, 1), countdown=4)
    time.sleep(0.5)
    res.revoke()
    revoked = wait_for(lambda: any(res.id in ids for ids in
                                   (app.control.inspect(destination=[w1], timeout=1).revoked() or {}).values()), 5)
    check("the revoke reaches the worker by broadcast", revoked)
    res.get(timeout=15, propagate=False)
    check("a revoked countdown task never runs", res.state == "REVOKED", res.state)
    res = sleeper.delay(60)
    check("a long task is STARTED", wait_for(lambda: res.state == "STARTED", 10), res.state)
    res.revoke(terminate=True, signal="SIGKILL")
    check("revoke(terminate=True) kills it: REVOKED", wait_for(lambda: res.state == "REVOKED", 10), res.state)

    section("canvas")
    g = group(add.s(i, i) for i in range(10))()
    check("a group of ten returns every result in order", g.get(timeout=20) == [i * 2 for i in range(10)])
    g.save()
    restored = GroupResult.restore(g.id, app=app)
    check("a saved group restores with its results", restored is not None and
          [x.id for x in restored.results] == [x.id for x in g.results])
    c = chord((add.s(i, i) for i in range(10)), tsum.s())()
    check("a chord's callback gets every header result (90)", c.get(timeout=20) == 90)
    check("the chord's counters are cleaned up", not r.keys(f"*{c.parent.id}.[jtsd]") if c.parent else True,
          r.keys("*chord*"))
    res = (add.s(1, 2) | mul.s(10) | add.s(5))()
    check("a chain passes each result on: (1+2)*10+5 = 35", res.get(timeout=20) == 35)
    bad = chord([add.s(1, 1), boom.s()], tsum.s())()
    bad.get(timeout=20, propagate=False)
    check("a chord with a failing header fails its callback", bad.state == "FAILURE", bad.state)
    res = chain(add.s(2, 2), group(mul.s(2), mul.s(3)), tsum.s())()
    check("a chain through a group into a callback: 8 + 12 = 20", res.get(timeout=20) == 20)

    section("remote control and inspection")
    insp = app.control.inspect(destination=[w1, w3], timeout=2)
    queues = {w: sorted(q["name"] for q in qs) for w, qs in (insp.active_queues() or {}).items()}
    check("active_queues lists each worker's queues",
          queues.get(w1) == ["default", "high", "low"] and queues.get(w3) == ["crash", "prio"], queues)
    stats = insp.stats() or {}
    check("stats come back from both workers", {w1, w3} <= set(stats) and "pool" in stats[w1])
    registered = insp.registered() or {}
    check("registered lists the tasks", "tasks.add" in registered.get(w1, []))
    reply = app.control.rate_limit("tasks.add", "600/m", destination=[w1], reply=True)
    check("rate_limit is acknowledged", reply and "ok" in reply[0][w1], reply)
    reply = app.control.add_consumer("extra", destination=[w1], reply=True)
    check("add_consumer starts consuming a new queue", reply and "ok" in reply[0][w1], reply)
    check("a task sent to it runs", whoami.apply_async(queue="extra").get(timeout=10)["queue"] == "extra")
    reply = app.control.cancel_consumer("extra", destination=[w1], reply=True)
    check("cancel_consumer stops it", reply and "ok" in reply[0][w1], reply)

    section("purge")
    for i in range(3):
        add.apply_async((i, i), queue="parked")
    check("three messages wait on an unconsumed queue", r.llen("parked") == 3, r.llen("parked"))
    purged = app.control.purge()
    check("purge() removes them", purged == 3 and r.llen("parked") == 0, purged)

    section("priorities")
    check("all six prioritised tasks ran", wait_for(lambda: r.llen(prio_key) == 6, 15), r.lrange(prio_key, 0, -1))
    check("in priority order, 0 first, ties in order", r.lrange(prio_key, 0, -1) == ["b0", "e0", "d3", "a5", "f7", "c9"],
          r.lrange(prio_key, 0, -1))

    section("worker killed mid-task (redelivery)")
    n = crash.get(timeout=60)
    took = time.time() - started_at
    check("the task is redelivered and completes on w3", n == 2, n)
    check(f"no earlier than the {VISIBILITY_TIMEOUT} s visibility timeout", took >= VISIBILITY_TIMEOUT - 1, took)
    check("it ran exactly twice", r.get(crash_key) == "2", r.get(crash_key))
    # The worker acknowledges after storing the result, so this can trail it.
    check("the unacked hash is empty again", wait_for(lambda: r.hlen("unacked") == 0, 5),
          {t: r.hget("unacked", t)[:200] for t in r.hkeys("unacked")})

    section("events")
    time.sleep(1)
    kinds = events_for(basic_id)
    check("task-sent, -received, -started, -succeeded seen for a task",
          {"task-sent", "task-received", "task-started", "task-succeeded"} <= set(kinds), kinds)
    check("task-retried seen for the retried task", "task-retried" in events_for(flaky_id), events_for(flaky_id))
    check("task-failed seen for the failed task", "task-failed" in events_for(failed_id), events_for(failed_id))
    hosts = {e.get("hostname") for e in events if e["type"] == "worker-heartbeat"}
    check("worker heartbeats from w1 and w3", {w1, w3} <= hosts, hosts)
    check("worker-online seen for w3", any(e["type"] == "worker-online" and e.get("hostname") == w3 for e in events))

    section("shutdown")
    app.control.shutdown(destination=[w1, w3])
    codes = {}
    for name in ("w1", "w3"):
        try:
            codes[name] = procs[name].wait(timeout=30)
        except subprocess.TimeoutExpired:
            codes[name] = None
    check("a broadcast shutdown stops both workers cleanly", codes == {"w1": 0, "w3": 0}, codes)
    if receiver:
        receiver[0].should_stop = True


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # a crash is a failed check, with its traceback
        import traceback
        traceback.print_exc()
        failures.append(repr(exc))
    finally:
        for p in procs.values():
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGKILL)
    print(f"\n{'FAILED: ' + ', '.join(failures) if failures else 'all checks passed'}")
    sys.exit(1 if failures else 0)
