# Runs real `rq worker` processes (and `rq cron`) against pg_redis and checks
# what RQ promises: results, failures and retries, dependencies, scheduled and
# repeated jobs, TTLs, cancel and stop, uniqueness, rate limits, groups,
# suspension, registries and worker heartbeats, callbacks, and workers killed
# with SIGKILL mid-job whose abandoned jobs are retried or failed once their
# heartbeat lapses. Exits non-zero if any check fails.
import os
import signal
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import redis
from rq import Callback, Queue, RateLimit, Repeat, Retry, Worker
from rq.command import send_shutdown_command, send_stop_job_command
from rq.cron import get_cron_job_ids
from rq.exceptions import DuplicateJobError
from rq.group import Group
from rq.job import Dependency, Job, JobStatus
from rq.results import Result
from rq.registry import (CanceledJobRegistry, DeferredJobRegistry, FailedJobRegistry, FinishedJobRegistry,
                         ScheduledJobRegistry, StartedJobRegistry)
from rq.suspension import resume, suspend

import jobs
from jobs import (add, asks_retry, boom, flaky, hang, on_failure, on_stopped, on_success, progress, record, sleeper, span, stamp,
                  until_flag)

URL = os.environ["REDIS_URL"]
conn = redis.Redis.from_url(URL)
r = jobs.r

# The heartbeat a worker keeps on its running job: it lapses this many
# seconds plus a minute after the worker dies, and then the job is abandoned.
MONITORING_INTERVAL = 2
ABANDONED_AFTER = MONITORING_INTERVAL + 60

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


def worker(name, queues, *extra):
    procs[name] = subprocess.Popen(
        # The failures the scenario causes on purpose would log tracebacks.
        ["rq", "worker", "--url", URL, "--name", name, "--logging_level", "CRITICAL",
         "--job-monitoring-interval", str(MONITORING_INTERVAL), *extra, *queues],
        start_new_session=True,
    )
    return name


def workers_named(queue=None):
    return {w.name for w in Worker.all(connection=conn, queue=queue)}


def status(job):
    return job.get_status(refresh=True)


def callbacks(job):
    return r.lrange(f"cb:{job.id}", 0, -1)


def done(job, timeout=15):
    return wait_for(lambda: status(job) in (JobStatus.FINISHED, JobStatus.FAILED, JobStatus.STOPPED,
                                            JobStatus.CANCELED), timeout)


def main():
    print(f"rq against {os.environ['REDIS_HOST']}:{os.environ['REDIS_PORT']} db {os.environ['REDIS_DB']}")
    high, default, low = Queue("high", connection=conn), Queue("default", connection=conn), Queue("low", connection=conn)
    victim, parked, limited = (Queue("victim", connection=conn), Queue("parked", connection=conn),
                               Queue("limited", connection=conn))

    # w1 serves three queues in order and runs the scheduler; w2 shares the
    # rate-limited queue with it; v1 and v2 are the workers that get killed.
    worker("w1", ["high", "default", "low", "limited"], "--with-scheduler")
    worker("w2", ["limited"])
    worker("v1", ["victim"])
    worker("v2", ["victim"])

    section("workers")
    check("four workers register", wait_for(lambda: {"w1", "w2", "v1", "v2"} <= workers_named(), 30),
          workers_named())

    # Two workers killed with SIGKILL while running a job each. Their jobs stay
    # STARTED until the job heartbeat lapses; then a worker's maintenance
    # treats them as abandoned: the one with a retry left goes back on its
    # queue, the other to the FailedJobRegistry. Started first, so the other
    # sections run while the heartbeat lapses.
    section("workers killed mid-job")
    retried_key, failed_key = f"hang:{uuid.uuid4()}", f"hang:{uuid.uuid4()}"
    retried = victim.enqueue(hang, retried_key, retry=Retry(max=1), on_failure=Callback(on_failure))
    abandoned = victim.enqueue(hang, failed_key, on_failure=Callback(on_failure))
    check("both jobs start", wait_for(lambda: status(retried) == status(abandoned) == JobStatus.STARTED, 15),
          (status(retried), status(abandoned)))
    started = StartedJobRegistry(queue=victim)
    check("the StartedJobRegistry holds both", {retried.id, abandoned.id} <= set(started.get_job_ids()),
          started.get_job_ids())
    for name in ("v1", "v2"):
        os.killpg(procs[name].pid, signal.SIGKILL)
        procs[name].wait()
    killed_at = time.time()
    check("both workers are gone", all(procs[n].returncode == -signal.SIGKILL for n in ("v1", "v2")))
    time.sleep(1)
    check("their jobs still read STARTED until the heartbeat lapses",
          status(retried) == status(abandoned) == JobStatus.STARTED)

    section("results")
    job = default.enqueue(add, 2, 3)
    result = job.latest_result(timeout=10)
    check("add(2, 3) returns 5, read with a blocking latest_result", result is not None and result.return_value == 5,
          result)
    check("status is finished", status(job) == JobStatus.FINISHED, status(job))
    check("return_value() reads it from the job", job.return_value(refresh=True) == 5)
    check("the job is in the FinishedJobRegistry", job.id in FinishedJobRegistry(queue=default).get_job_ids())
    fetched = Job.fetch(job.id, connection=conn)
    check("Job.fetch sees func, args and timestamps", fetched.func_name == "jobs.add" and fetched.args == (2, 3)
          and fetched.started_at and fetched.ended_at)
    many = [default.enqueue(add, i, 1) for i in range(5)]
    for j in many:
        done(j)
    fetched = Job.fetch_many([j.id for j in many], connection=conn)
    check("fetch_many reads five results back", [j.return_value() for j in fetched] == [1, 2, 3, 4, 5])
    job = default.enqueue(progress, 3)
    done(job)
    job.refresh()
    check("meta saved by the job is visible to the caller", job.get_meta()["progress"] == 3, job.meta)

    section("suspension and queue order")
    # A worker checks for suspension between jobs, so suspend while w1 is busy:
    # once its job is done it takes no other until resumed.
    key = f"busy:{uuid.uuid4()}"
    busy = default.enqueue(sleeper, key, 1)
    wait_for(lambda: r.get(key) == "running", 10)
    suspend(conn)
    order_key = f"order:{uuid.uuid4()}"
    low_job = low.enqueue(record, order_key, "low")
    default.enqueue(record, order_key, "default")
    high.enqueue(record, order_key, "high")
    first = default.enqueue(record, order_key, "front", at_front=True)
    done(busy)
    time.sleep(1.5)
    check("a suspended worker takes no jobs", r.llen(order_key) == 0 and status(low_job) == JobStatus.QUEUED)
    check("and reads as suspended", Worker.find_by_key(Worker.redis_worker_namespace_prefix + "w1",
                                                       connection=conn).get_state() == "suspended")
    check("at_front put a job first in its queue", default.job_ids[0] == first.id)
    check("queue counts are read back", (high.count, default.count, low.count) == (1, 2, 1),
          (high.count, default.count, low.count))
    resume(conn)
    wait_for(lambda: r.llen(order_key) == 4, 15)
    check("resumed, w1 drains queues in the order it was given",
          r.lrange(order_key, 0, -1) == ["high", "front", "default", "low"], r.lrange(order_key, 0, -1))

    section("failures and retries")
    job = default.enqueue(boom, "kaput", failure_ttl=30)
    done(job)
    check("a raising job is failed", status(job) == JobStatus.FAILED, status(job))
    failed = FailedJobRegistry(queue=default)
    check("it is in the FailedJobRegistry", job.id in failed.get_job_ids())
    check("which counts it", failed.count >= 1, failed.count)
    job.refresh()
    check("with its traceback", "kaput" in (job.latest_result().exc_string or ""))
    check("failure_ttl sets the job's TTL", 0 < conn.ttl(job.key) <= 30, conn.ttl(job.key))
    key = f"flaky:{uuid.uuid4()}"
    t0 = time.time()
    job = default.enqueue(flaky, key, 2, retry=Retry(max=3, interval=[1, 1]))
    seen = set()
    wait_for(lambda: seen.add(status(job)) or JobStatus.FINISHED in seen or JobStatus.FAILED in seen, 20, 0.05)
    check("a job failing twice finishes on its third attempt", job.return_value(refresh=True) == 3,
          (status(job), r.get(key)))
    check("waiting out its retry intervals as a scheduled job", JobStatus.SCHEDULED in seen, seen)
    check("one retry is left", Job.fetch(job.id, connection=conn).retries_left == 1)
    key = f"asks:{uuid.uuid4()}"
    job = default.enqueue(asks_retry, key)
    done(job)
    kinds = [x.type.name for x in job.results()]
    check("a job returning Retry runs again, each run's result kept", kinds == ["SUCCESSFUL", "RETRIED"] and
          job.return_value(refresh=True) == 2, kinds)
    check("Result.count counts them", Result.count(job) == 2, Result.count(job))
    key = f"flag:{uuid.uuid4()}"
    job = default.enqueue(until_flag, key, retry=Retry(max=2))
    done(job)
    check("past its retries a job is failed", status(job) == JobStatus.FAILED, status(job))
    r.set(key, "go")
    failed.requeue(job.id)
    done(job)
    check("requeued from the FailedJobRegistry, it finishes", job.return_value(refresh=True) == "went")
    check("and leaves the registry", job.id not in failed.get_job_ids())

    section("callbacks")
    ok = default.enqueue(add, 1, 1, on_success=Callback(on_success), on_failure=Callback(on_failure))
    bad = default.enqueue(boom, "x", on_success=Callback(on_success), on_failure=Callback(on_failure))
    done(ok), done(bad)
    check("on_success gets the result", wait_for(lambda: callbacks(ok) == ["success:2"], 5), callbacks(ok))
    check("on_failure gets the exception", wait_for(lambda: callbacks(bad) == ["failure:ValueError"], 5),
          callbacks(bad))

    section("dependencies")
    key = f"sleep:{uuid.uuid4()}"
    parent = default.enqueue(sleeper, key, 1)
    child = default.enqueue(add, 10, 20, depends_on=parent)
    check("a dependent job waits deferred", status(child) == JobStatus.DEFERRED, status(child))
    check("in the DeferredJobRegistry", child.id in DeferredJobRegistry(queue=default).get_job_ids())
    done(child)
    check("it runs once its parent finished", child.return_value(refresh=True) == 30 and
          Job.fetch(child.id, connection=conn).started_at >= Job.fetch(parent.id, connection=conn).ended_at)
    bad_parent = default.enqueue(boom, "parent")
    strict = default.enqueue(add, 1, 1, depends_on=bad_parent)
    lenient = default.enqueue(add, 2, 2, depends_on=Dependency(jobs=[bad_parent], allow_failure=True))
    done(lenient)
    check("allow_failure runs after a failed parent", lenient.return_value(refresh=True) == 4)
    check("a strict dependent stays deferred", status(strict) == JobStatus.DEFERRED, status(strict))
    a, b = default.enqueue(add, 1, 2), default.enqueue(add, 3, 4)
    both = default.enqueue(add, 5, 5, depends_on=[a, b])
    done(both)
    check("a job depending on two runs after both", both.return_value(refresh=True) == 10 and
          status(a) == status(b) == JobStatus.FINISHED)

    section("scheduled and repeated jobs")
    t0 = time.time()
    later = default.enqueue_in(timedelta(seconds=2), stamp)
    at = datetime.now(timezone.utc) + timedelta(seconds=2)
    at_job = default.enqueue_at(at, stamp)
    check("enqueue_in parks the job as scheduled", status(later) == JobStatus.SCHEDULED, status(later))
    scheduled = ScheduledJobRegistry(queue=default)
    check("in the ScheduledJobRegistry with its time",
          later.id in scheduled.get_job_ids() and scheduled.get_scheduled_time(later) is not None)
    done(later), done(at_job)
    # RQ schedules to the whole second (the registry's score is a Unix time
    # in seconds), so a job may run up to a second before the exact instant.
    check("enqueue_in runs it no earlier than its second", later.return_value(refresh=True) >= int(t0 + 2),
          later.return_value() and later.return_value() - t0)
    check("enqueue_at runs it no earlier than its second", at_job.return_value(refresh=True) >= int(at.timestamp()),
          at_job.return_value() and at_job.return_value() - at.timestamp())
    key = f"repeat:{uuid.uuid4()}"
    default.enqueue(record, key, "tick", repeat=Repeat(times=2, interval=1))
    check("Repeat(times=2) runs a job three times", wait_for(lambda: r.llen(key) == 3, 15), r.llen(key))

    section("TTLs")
    job = parked.enqueue(add, 1, 1, ttl=1)
    check("a queued job with ttl=1 exists", Job.exists(job.id, connection=conn))
    check("and is gone after its ttl", wait_for(lambda: not Job.exists(job.id, connection=conn), 5))
    job = default.enqueue(add, 1, 1, result_ttl=2)
    done(job)
    check("result_ttl=2 sets the finished job's TTL", 0 < conn.ttl(job.key) <= 2, conn.ttl(job.key))
    check("and the job goes with it", wait_for(lambda: not Job.exists(job.id, connection=conn), 5))
    job = default.enqueue(add, 1, 1, result_ttl=0)
    check("result_ttl=0 deletes the job as soon as it finishes",
          wait_for(lambda: not Job.exists(job.id, connection=conn), 10))

    section("cancel, stop and uniqueness")
    job = parked.enqueue(add, 1, 1)
    job.cancel()
    check("a cancelled job is CANCELED", status(job) == JobStatus.CANCELED, status(job))
    check("off its queue, into the CanceledJobRegistry",
          job.id not in parked.job_ids and job.id in CanceledJobRegistry(queue=parked).get_job_ids())
    key = f"stop:{uuid.uuid4()}"
    job = default.enqueue(sleeper, key, 60, on_stopped=Callback(on_stopped))
    check("a long job starts", wait_for(lambda: r.get(key) == "running" and status(job) == JobStatus.STARTED, 10))
    send_stop_job_command(conn, job.id)
    check("send_stop_job_command stops it over pub/sub", wait_for(lambda: status(job) == JobStatus.STOPPED, 10),
          status(job))
    check("on_stopped is called", wait_for(lambda: callbacks(job) == ["stopped"], 5), callbacks(job))
    job_id = f"unique-{uuid.uuid4()}"
    parked.enqueue(add, 1, 1, job_id=job_id, unique=True)
    try:
        parked.enqueue(add, 2, 2, job_id=job_id, unique=True)
        dup = False
    except DuplicateJobError:
        dup = True
    check("a second unique job with the same id is refused", dup)
    check("and the first one is untouched", Job.fetch(job_id, connection=conn).args == (1, 1))
    job_id = f"unique-{uuid.uuid4()}"
    parked.enqueue_in(timedelta(seconds=30), add, 1, 1, job_id=job_id, unique=True)
    try:
        parked.enqueue_in(timedelta(seconds=30), add, 2, 2, job_id=job_id, unique=True)
        dup = False
    except DuplicateJobError:
        dup = True
    check("and so is a second unique scheduled job", dup)
    parked.empty()
    check("Queue.empty() clears a queue", parked.count == 0)

    section("rate limit and groups")
    key = f"span:{uuid.uuid4()}"
    limited_jobs = [limited.enqueue(span, key, 0.6, rate_limit=RateLimit("one-at-a-time", 1)) for _ in range(3)]
    check("past the limit, jobs wait as rate_limited",
          any(status(j) == JobStatus.RATE_LIMITED for j in limited_jobs), [status(j) for j in limited_jobs])
    for j in limited_jobs:
        done(j)
    spans = sorted(tuple(map(float, s.split(":"))) for s in r.lrange(key, 0, -1))
    check("three jobs ran on two workers", len(spans) == 3, spans)
    check("never two at a time", all(spans[i][1] <= spans[i + 1][0] for i in range(len(spans) - 1)), spans)
    # On a queue nobody consumes: the first job holds the only slot, the
    # second waits; cancelling the first hands its slot to the second.
    rl = RateLimit("parked-limit", 1)
    holder, waiter = parked.enqueue(add, 1, 2, rate_limit=rl), parked.enqueue(add, 3, 4, rate_limit=rl)
    check("the second job waits for the slot", (status(holder), status(waiter)) ==
          (JobStatus.QUEUED, JobStatus.RATE_LIMITED), (status(holder), status(waiter)))
    holder.cancel()
    check("cancelling the holder promotes the waiter", status(waiter) == JobStatus.QUEUED and
          parked.job_ids == [waiter.id], (status(waiter), parked.job_ids))
    burst = subprocess.run(["rq", "worker", "--url", URL, "--burst", "--logging_level", "CRITICAL", "parked"],
                           timeout=30)
    check("a --burst worker drains the queue and exits", burst.returncode == 0 and
          waiter.return_value(refresh=True) == 7, burst.returncode)
    group = Group.create(connection=conn)
    group.enqueue_many(default, [Queue.prepare_data(add, (i, i)) for i in range(5)])
    members = group.get_jobs()
    for j in members:
        done(j)
    check("a group's jobs all run", sorted(j.return_value(refresh=True) for j in members) == [0, 2, 4, 6, 8])
    check("the group is fetched back by name", len(Group.fetch(group.name, connection=conn).get_jobs()) == 5)

    section("cron")
    cron = subprocess.Popen(["rq", "cron", "--url", URL, "--logging-level", "WARNING", "cron_config.py"],
                            start_new_session=True)
    procs["cron"] = cron
    check("rq cron enqueues an interval job repeatedly",
          wait_for(lambda: len(get_cron_job_ids("heartbeat", conn)) >= 2, 15),
          get_cron_job_ids("heartbeat", conn))
    check("and the workers run them", wait_for(lambda: r.llen("cron:ticks") >= 2, 10), r.llen("cron:ticks"))
    cron.send_signal(signal.SIGTERM)
    try:
        cron.wait(timeout=10)
    except subprocess.TimeoutExpired:
        pass

    section("workers and heartbeats")
    w1 = Worker.find_by_key(Worker.redis_worker_namespace_prefix + "w1", connection=conn)
    check("w1 is read back with its queues", w1 is not None and w1.queue_names() == ["high", "default", "low",
                                                                                    "limited"])
    age = (datetime.now(timezone.utc) - w1.last_heartbeat.replace(tzinfo=timezone.utc)).total_seconds()
    check("its heartbeat is recent", age < 30, age)
    check("its counters add up", w1.successful_job_count > 20 and w1.failed_job_count >= 3,
          (w1.successful_job_count, w1.failed_job_count))
    check("Worker.count per queue", Worker.count(connection=conn, queue=limited) == 2)

    section("workers killed mid-job (after the heartbeat lapsed)")
    remaining = killed_at + ABANDONED_AFTER + 1 - time.time()
    if remaining > 0:
        time.sleep(remaining)
    # A new worker on the queue runs maintenance as it starts: it finds the
    # lapsed jobs in the StartedJobRegistry and the dead workers' lapsed keys.
    worker("v3", ["victim"])
    check("the job with a retry left is requeued and finishes on the new worker",
          wait_for(lambda: status(retried) == JobStatus.FINISHED, 30), status(retried))
    check("its second attempt ran", retried.return_value(refresh=True) == 2 and r.get(retried_key) == "2")
    check("the job without one moves to the FailedJobRegistry",
          wait_for(lambda: abandoned.id in FailedJobRegistry(queue=victim).get_job_ids(), 10))
    check("as FAILED, through AbandonedJobError", status(abandoned) == JobStatus.FAILED and
          "AbandonedJobError" in (Job.fetch(abandoned.id, connection=conn).latest_result().exc_string or ""))
    check("its failure callback is called", callbacks(abandoned) == ["failure:AbandonedJobError"],
          callbacks(abandoned))
    check("neither is left in the StartedJobRegistry", not ({retried.id, abandoned.id} & set(started.get_job_ids())))
    check("the dead workers are dropped from the registry", workers_named(victim) == {"v3"}, workers_named(victim))
    check("it never ran twice by mistake", r.get(failed_key) == "1", r.get(failed_key))

    section("shutdown")
    for name in ("w1", "w2", "v3"):
        send_shutdown_command(conn, name)
    codes = {}
    for name in ("w1", "w2", "v3"):
        try:
            codes[name] = procs[name].wait(timeout=20)
        except subprocess.TimeoutExpired:
            codes[name] = None
    check("send_shutdown_command stops each worker cleanly", codes == {"w1": 0, "w2": 0, "v3": 0}, codes)
    check("and they unregister", wait_for(lambda: not workers_named(), 5), workers_named())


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
