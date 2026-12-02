# Loaded by `rq cron`: one job enqueued every second.
from rq import cron

import jobs

cron.register(jobs.record, queue_name="default", args=("cron:ticks", "tick"), interval=1, name="heartbeat")
