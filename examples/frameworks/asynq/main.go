package main

// asynq against pg_redis: a scenario that enqueues, schedules, retries,
// archives, deduplicates, times out, cancels, groups and recovers tasks on real
// asynq servers running in worker subprocesses, and checks each outcome
// through the events the handlers record and asynq's own Inspector.

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/hibiken/asynq"
)

func redisOpt() asynq.RedisClientOpt {
	db, _ := strconv.Atoi(env("REDIS_DB", "0"))
	return asynq.RedisClientOpt{
		Addr:     env("REDIS_HOST", "127.0.0.1") + ":" + env("REDIS_PORT", "6379"),
		Password: os.Getenv("REDIS_PASSWORD"),
		DB:       db,
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

var failures int

func check(name string, ok bool, detail string, args ...any) {
	mark := "ok  "
	if !ok {
		mark = "FAIL"
		failures++
	}
	fmt.Printf("  %s %s: %s\n", mark, name, fmt.Sprintf(detail, args...))
}

func must[T any](v T, err error) T {
	if err != nil {
		fmt.Printf("  FAIL unexpected error: %v\n", err)
		os.Exit(1)
	}
	return v
}

func events() []event {
	f, err := os.Open(eventsPath)
	if err != nil {
		return nil
	}
	defer f.Close()
	var out []event
	s := bufio.NewScanner(f)
	for s.Scan() {
		var e event
		if json.Unmarshal(s.Bytes(), &e) == nil {
			out = append(out, e)
		}
	}
	return out
}

func find(pred func(event) bool) []event {
	var out []event
	for _, e := range events() {
		if pred(e) {
			out = append(out, e)
		}
	}
	return out
}

// Waits until at least n events match, or the timeout passes.
func waitFor(timeout time.Duration, n int, pred func(event) bool) []event {
	deadline := time.Now().Add(timeout)
	for {
		got := find(pred)
		if len(got) >= n || time.Now().After(deadline) {
			return got
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func evFor(id, ev string) func(event) bool {
	return func(e event) bool { return e.ID == id && e.Ev == ev }
}

func startWorker(role string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "worker", role)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		fmt.Printf("  FAIL start worker %s: %v\n", role, err)
		os.Exit(1)
	}
	return cmd
}

func state(insp *asynq.Inspector, queue, id string) string {
	info, err := insp.GetTaskInfo(queue, id)
	if err != nil {
		return "error: " + err.Error()
	}
	return info.State.String()
}

func waitState(insp *asynq.Inspector, queue, id, want string, timeout time.Duration) string {
	deadline := time.Now().Add(timeout)
	for {
		s := state(insp, queue, id)
		if s == want || time.Now().After(deadline) {
			return s
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func main() {
	if len(os.Args) > 2 && os.Args[1] == "worker" {
		runWorker(os.Args[2])
		return
	}
	os.Remove(eventsPath)
	opt := redisOpt()
	fmt.Printf("asynq scenario on %s db %d\n", opt.Addr, opt.DB)
	client := asynq.NewClient(opt)
	defer client.Close()
	insp := asynq.NewInspector(opt)
	defer insp.Close()
	start := time.Now()

	// --- A worker killed hard mid-task. asynq's lease (30s) lapses, and a
	// recoverer 30s past that hands the task back for a retry. Started first,
	// since that takes over a minute; the rest runs meanwhile.
	fmt.Println("crash: worker killed with SIGKILL mid-task")
	crashy := startWorker("crashy")
	crashTask := must(client.Enqueue(asynq.NewTask("crash", []byte("c1")), asynq.Queue("crash"), asynq.MaxRetry(3)))
	started := waitFor(20*time.Second, 1, evFor(crashTask.ID, "start"))
	check("crash task picked up", len(started) == 1 && started[0].Worker == "crashy", "%d start events", len(started))
	crashy.Process.Signal(syscall.SIGKILL)
	crashy.Wait()
	killedAt := time.Now()
	check("crash task left active after kill", state(insp, "crash", crashTask.ID) == "active", "state %s", state(insp, "crash", crashTask.ID))

	// --- Strict priorities: enqueued before any worker serves the queues.
	fmt.Println("priority: strict order across critical, default, low")
	for i := 0; i < 3; i++ {
		must(client.Enqueue(asynq.NewTask("prio", []byte("low-"+strconv.Itoa(i))), asynq.Queue("low")))
		must(client.Enqueue(asynq.NewTask("prio", []byte("default-"+strconv.Itoa(i))), asynq.Queue("default")))
		must(client.Enqueue(asynq.NewTask("prio", []byte("critical-"+strconv.Itoa(i))), asynq.Queue("critical")))
	}
	qi := must(insp.GetQueueInfo("critical"))
	check("pending before workers", qi.Pending == 3 && qi.Size == 3, "critical pending=%d size=%d", qi.Pending, qi.Size)

	worker := startWorker("main")
	prio := waitFor(20*time.Second, 9, func(e event) bool { return e.Type == "prio" && e.Ev == "done" })
	var order []string
	for _, e := range prio {
		order = append(order, strings.Split(e.Payload, "-")[0])
	}
	want := "critical,critical,critical,default,default,default,low,low,low"
	check("processed in priority order", strings.Join(order, ",") == want, "%s", strings.Join(order, ","))

	// --- Plain task with a result and retention.
	fmt.Println("enqueue: result written and kept as completed")
	email := must(client.Enqueue(asynq.NewTask("email:send", []byte("ada@example.com")), asynq.Queue("jobs"), asynq.Retention(time.Hour)))
	st := waitState(insp, "jobs", email.ID, "completed", 10*time.Second)
	info := must(insp.GetTaskInfo("jobs", email.ID))
	check("completed with result", st == "completed" && string(info.Result) == "sent:ada@example.com",
		"state %s result %q", st, info.Result)

	// --- Scheduled tasks.
	fmt.Println("schedule: ProcessIn and ProcessAt")
	at := time.Now().Add(3 * time.Second)
	in := must(client.Enqueue(asynq.NewTask("email:send", []byte("later")), asynq.Queue("jobs"), asynq.ProcessIn(2*time.Second)))
	atTask := must(client.Enqueue(asynq.NewTask("email:send", []byte("at")), asynq.Queue("jobs"), asynq.ProcessAt(at)))
	sched := must(insp.ListScheduledTasks("jobs"))
	check("both listed as scheduled", len(sched) == 2, "%d scheduled", len(sched))
	inDone := waitFor(10*time.Second, 1, evFor(in.ID, "start"))
	atDone := waitFor(10*time.Second, 1, evFor(atTask.ID, "start"))
	check("ProcessIn ran no earlier than due", len(inDone) == 1 && inDone[0].At >= in.NextProcessAt.Truncate(time.Second).UnixMilli(),
		"due %s, ran %v", in.NextProcessAt.Format("15:04:05.000"), times(inDone))
	check("ProcessAt ran no earlier than due", len(atDone) == 1 && atDone[0].At >= at.Truncate(time.Second).UnixMilli(),
		"due %s, ran %v", at.Format("15:04:05.000"), times(atDone))

	// --- Retries with the server's RetryDelayFunc (n+1 seconds).
	fmt.Println("retry: custom RetryDelayFunc, archive, SkipRetry, RevokeTask")
	flaky := must(client.Enqueue(asynq.NewTask("flaky", []byte("2")), asynq.Queue("jobs"), asynq.MaxRetry(5), asynq.Retention(time.Hour)))
	broken := must(client.Enqueue(asynq.NewTask("broken", []byte("b1")), asynq.Queue("jobs"), asynq.MaxRetry(1)))
	broken2 := must(client.Enqueue(asynq.NewTask("broken", []byte("b2")), asynq.Queue("jobs"), asynq.MaxRetry(0)))
	poison := must(client.Enqueue(asynq.NewTask("poison", nil), asynq.Queue("jobs"), asynq.MaxRetry(10)))
	revoke := must(client.Enqueue(asynq.NewTask("revoke", nil), asynq.Queue("jobs"), asynq.MaxRetry(10)))

	firstErr := waitFor(10*time.Second, 1, func(e event) bool { return e.ID == flaky.ID && strings.HasPrefix(e.Ev, "error") })
	// The handler reports its error before it returns, and asynq moves the
	// task to the retry set only after: look until it is there, briefly.
	var retryList []*asynq.TaskInfo
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		retryList = must(insp.ListRetryTasks("jobs"))
		if containsID(retryList, flaky.ID) || time.Now().After(deadline) {
			break
		}
	}
	check("failed task waits in the retry set", containsID(retryList, flaky.ID), "%d in retry", len(retryList))
	_ = firstErr
	st = waitState(insp, "jobs", flaky.ID, "completed", 15*time.Second)
	info = must(insp.GetTaskInfo("jobs", flaky.ID))
	starts := find(evFor(flaky.ID, "start"))
	check("flaky succeeded on third attempt", st == "completed" && len(starts) == 3 && info.Retried == 2,
		"state %s, %d attempts, retried %d", st, len(starts), info.Retried)
	if len(starts) == 3 {
		// asynq keeps due times in whole seconds, so a delay of d runs
		// between d-1s and d after the failure (plus the forwarder's
		// 500ms poll). The default backoff would wait 15s or more.
		gap1, gap2 := starts[1].At-starts[0].At, starts[2].At-starts[1].At
		check("retry delays follow RetryDelayFunc", gap1 < 2000 && gap2 >= 1000 && gap2 < 3000,
			"gaps %dms, %dms (want 1s and 2s, to the second)", gap1, gap2)
	}
	check("broken archived after its retries", waitState(insp, "jobs", broken.ID, "archived", 15*time.Second) == "archived",
		"state %s, %d attempts", state(insp, "jobs", broken.ID), len(find(evFor(broken.ID, "start"))))
	check("MaxRetry(0) archived at once", waitState(insp, "jobs", broken2.ID, "archived", 10*time.Second) == "archived",
		"state %s", state(insp, "jobs", broken2.ID))
	check("SkipRetry archived without retrying", waitState(insp, "jobs", poison.ID, "archived", 10*time.Second) == "archived" &&
		len(find(evFor(poison.ID, "start"))) == 1, "state %s", state(insp, "jobs", poison.ID))
	waitFor(10*time.Second, 1, func(e event) bool { return e.ID == revoke.ID && strings.HasPrefix(e.Ev, "error") })
	time.Sleep(300 * time.Millisecond)
	_, err := insp.GetTaskInfo("jobs", revoke.ID)
	check("RevokeTask neither retried nor archived", errors.Is(err, asynq.ErrTaskNotFound), "lookup: %v", err)

	archived := must(insp.ListArchivedTasks("jobs"))
	info = must(insp.GetTaskInfo("jobs", broken.ID))
	check("archive lists them with the last error", len(archived) == 3 && info.LastErr == "broken: not allowed yet",
		"%d archived, last error %q", len(archived), info.LastErr)

	// Run one archived task again once it can succeed; delete another.
	os.WriteFile("/tmp/allow-b1", nil, 0o644)
	must(0, insp.RunTask("jobs", broken.ID))
	ran := waitFor(10*time.Second, 1, evFor(broken.ID, "done"))
	check("RunTask on an archived task processes it", len(ran) == 1, "%d done events", len(ran))
	must(0, insp.DeleteTask("jobs", poison.ID))
	_, err = insp.GetTaskInfo("jobs", poison.ID)
	check("DeleteTask removes an archived task", errors.Is(err, asynq.ErrTaskNotFound), "lookup: %v", err)
	n := must(insp.DeleteAllArchivedTasks("jobs"))
	check("DeleteAllArchivedTasks empties the archive", n == 1 && len(must(insp.ListArchivedTasks("jobs"))) == 0, "deleted %d", n)

	// --- Uniqueness.
	fmt.Println("unique: Unique(ttl) and TaskID")
	u1, err1 := client.Enqueue(asynq.NewTask("email:send", []byte("once")), asynq.Queue("jobs"), asynq.Unique(time.Minute), asynq.ProcessIn(time.Hour))
	_, err2 := client.Enqueue(asynq.NewTask("email:send", []byte("once")), asynq.Queue("jobs"), asynq.Unique(time.Minute), asynq.ProcessIn(time.Hour))
	check("duplicate within the TTL refused", err1 == nil && errors.Is(err2, asynq.ErrDuplicateTask), "first %v, second %v", err1, err2)
	_, err3 := client.Enqueue(asynq.NewTask("email:send", []byte("other")), asynq.Queue("jobs"), asynq.Unique(time.Minute), asynq.ProcessIn(time.Hour))
	check("different payload accepted", err3 == nil, "%v", err3)
	must(0, insp.DeleteTask("jobs", u1.ID))
	_, err4 := client.Enqueue(asynq.NewTask("email:send", []byte("once")), asynq.Queue("jobs"), asynq.Unique(time.Minute), asynq.ProcessIn(time.Hour))
	check("deleting the task releases its lock", err4 == nil, "%v", err4)
	_, e5 := client.Enqueue(asynq.NewTask("email:send", []byte("x")), asynq.Queue("jobs"), asynq.TaskID("order-42"), asynq.ProcessIn(time.Hour))
	_, e6 := client.Enqueue(asynq.NewTask("email:send", []byte("y")), asynq.Queue("jobs"), asynq.TaskID("order-42"), asynq.ProcessIn(time.Hour))
	check("custom TaskID conflict refused", e5 == nil && errors.Is(e6, asynq.ErrTaskIDConflict), "first %v, second %v", e5, e6)
	n = must(insp.DeleteAllScheduledTasks("jobs"))
	check("DeleteAllScheduledTasks", n == 3, "deleted %d", n)

	// --- Timeouts and deadlines.
	fmt.Println("timeout: Timeout and Deadline end the handler's context")
	to := must(client.Enqueue(asynq.NewTask("slow", []byte("timeout")), asynq.Queue("jobs"), asynq.Timeout(time.Second), asynq.MaxRetry(0)))
	dl := must(client.Enqueue(asynq.NewTask("slow", []byte("deadline")), asynq.Queue("jobs"), asynq.Deadline(time.Now().Add(1500*time.Millisecond)), asynq.MaxRetry(0)))
	for _, t := range []*asynq.TaskInfo{to, dl} {
		s := waitState(insp, "jobs", t.ID, "archived", 10*time.Second)
		info := must(insp.GetTaskInfo("jobs", t.ID))
		check(string(t.Payload)+" exceeded", s == "archived" && strings.Contains(info.LastErr, "deadline exceeded"),
			"state %s, last error %q", s, info.LastErr)
	}

	// --- Cancellation over pub/sub.
	fmt.Println("cancel: Inspector.CancelProcessing")
	slow := must(client.Enqueue(asynq.NewTask("slow", []byte("cancel-me")), asynq.Queue("jobs"), asynq.MaxRetry(0)))
	waitFor(10*time.Second, 1, evFor(slow.ID, "start"))
	active := must(insp.ListActiveTasks("jobs"))
	check("listed as active", containsID(active, slow.ID), "%d active", len(active))
	must(0, insp.CancelProcessing(slow.ID))
	canceled := waitFor(10*time.Second, 1, evFor(slow.ID, "error:context canceled"))
	check("handler's context canceled", len(canceled) == 1, "%d cancel events", len(canceled))

	// --- Pause and resume a queue.
	fmt.Println("pause: PauseQueue holds tasks, UnpauseQueue releases them")
	must(0, insp.PauseQueue("jobs"))
	held := must(client.Enqueue(asynq.NewTask("email:send", []byte("held")), asynq.Queue("jobs")))
	time.Sleep(1500 * time.Millisecond)
	qi = must(insp.GetQueueInfo("jobs"))
	check("paused queue keeps its task pending", qi.Paused && state(insp, "jobs", held.ID) == "pending", "paused %v, state %s", qi.Paused, state(insp, "jobs", held.ID))
	must(0, insp.UnpauseQueue("jobs"))
	check("unpaused queue runs it", len(waitFor(10*time.Second, 1, evFor(held.ID, "done"))) == 1, "processed after unpause")

	// --- Aggregation: three tasks in a group become one.
	fmt.Println("group: three grouped tasks aggregated into one")
	for _, p := range []string{"a", "b"} {
		must(client.Enqueue(asynq.NewTask("batch-item", []byte(p)), asynq.Queue("batches"), asynq.Group("g1")))
	}
	groups := must(insp.Groups("batches"))
	agg := must(insp.ListAggregatingTasks("batches", "g1"))
	check("group holds its tasks", len(groups) == 1 && groups[0].Group == "g1" && groups[0].Size == 2 && len(agg) == 2,
		"%d groups, %d aggregating", len(groups), len(agg))
	must(client.Enqueue(asynq.NewTask("batch-item", []byte("c")), asynq.Queue("batches"), asynq.Group("g1")))
	batch := waitFor(15*time.Second, 1, func(e event) bool { return e.Type == "batch" && e.Ev == "done" })
	// A group is a sorted set scored in whole seconds: tasks added in the
	// same second come back in member (task ID) order, as in Redis.
	check("aggregated into one task", len(batch) == 1 && sortedBatch(batch[0].Payload) == "g1=a,b,c", "%v", payloads(batch))
	// A group below the maximum size is aggregated once the grace period
	// (5s) passes with nothing new.
	lone := time.Now()
	must(client.Enqueue(asynq.NewTask("batch-item", []byte("solo")), asynq.Queue("batches"), asynq.Group("g2")))
	batch = waitFor(15*time.Second, 1, func(e event) bool { return e.Type == "batch" && e.Ev == "done" && e.Payload == "g2=solo" })
	check("smaller group aggregated after the grace period", len(batch) == 1 && batch[0].At-lone.UnixMilli() >= 4000,
		"after %v", time.Duration(firstAt(batch)-lone.UnixMilli())*time.Millisecond)

	// --- Inspector operations on a queue no server serves.
	fmt.Println("inspector: update, archive, run and delete tasks; delete a queue")
	s1 := must(client.Enqueue(asynq.NewTask("email:send", []byte("v1")), asynq.Queue("scratch"), asynq.ProcessIn(time.Hour)))
	must(0, insp.UpdateTaskPayload("scratch", s1.ID, []byte("v2")))
	check("UpdateTaskPayload", string(must(insp.GetTaskInfo("scratch", s1.ID)).Payload) == "v2", "payload updated")
	must(0, insp.ArchiveTask("scratch", s1.ID))
	check("ArchiveTask", state(insp, "scratch", s1.ID) == "archived", "state %s", state(insp, "scratch", s1.ID))
	for i := 0; i < 2; i++ {
		must(client.Enqueue(asynq.NewTask("email:send", []byte("s"+strconv.Itoa(i))), asynq.Queue("scratch"), asynq.ProcessIn(time.Hour)))
	}
	n = must(insp.ArchiveAllScheduledTasks("scratch"))
	check("ArchiveAllScheduledTasks", n == 2, "archived %d", n)
	n = must(insp.RunAllArchivedTasks("scratch"))
	pending := must(insp.ListPendingTasks("scratch"))
	check("RunAllArchivedTasks makes them pending", n == 3 && len(pending) == 3, "ran %d, %d pending", n, len(pending))
	n = must(insp.ArchiveAllPendingTasks("scratch"))
	check("ArchiveAllPendingTasks", n == 3, "archived %d", n)
	must(insp.DeleteAllArchivedTasks("scratch"))
	must(client.Enqueue(asynq.NewTask("email:send", []byte("p")), asynq.Queue("scratch")))
	n = must(insp.DeleteAllPendingTasks("scratch"))
	check("DeleteAllPendingTasks", n == 1, "deleted %d", n)
	sc := must(client.Enqueue(asynq.NewTask("email:send", []byte("r")), asynq.Queue("scratch"), asynq.ProcessIn(time.Hour)))
	n = must(insp.RunAllScheduledTasks("scratch"))
	check("RunAllScheduledTasks", n == 1 && state(insp, "scratch", sc.ID) == "pending", "ran %d", n)
	errBusy := insp.DeleteQueue("scratch", false)
	must(0, insp.DeleteTask("scratch", sc.ID))
	errEmpty := insp.DeleteQueue("scratch", false)
	check("DeleteQueue refuses a non-empty queue, then deletes it", errors.Is(errBusy, asynq.ErrQueueNotEmpty) && errEmpty == nil &&
		!hasAll(must(insp.Queues()), "scratch"), "busy: %v, empty: %v", errBusy, errEmpty)
	completed := must(insp.ListCompletedTasks("jobs"))
	check("ListCompletedTasks keeps retained tasks", containsID(completed, email.ID) && containsID(completed, flaky.ID),
		"%d completed", len(completed))

	// --- Periodic tasks from the Scheduler.
	fmt.Println("scheduler: periodic task every second")
	scheduler := asynq.NewScheduler(opt, &asynq.SchedulerOpts{LogLevel: asynq.WarnLevel, HeartbeatInterval: time.Second})
	entryID := must(scheduler.Register("@every 1s", asynq.NewTask("periodic", []byte("tick")), asynq.Queue("jobs")))
	must(0, scheduler.Start())
	ticks := waitFor(10*time.Second, 2, func(e event) bool { return e.Type == "periodic" && e.Ev == "done" })
	check("periodic task ran repeatedly", len(ticks) >= 2, "%d runs", len(ticks))
	entries := must(insp.SchedulerEntries())
	check("Inspector lists the scheduler entry", len(entries) == 1 && entries[0].ID == entryID && entries[0].Spec == "@every 1s",
		"%d entries", len(entries))
	enq := must(insp.ListSchedulerEnqueueEvents(entryID))
	check("Inspector lists its enqueue events", len(enq) >= 2, "%d events", len(enq))
	scheduler.Shutdown()

	// --- Inspector: queues, stats, servers.
	fmt.Println("inspect: queues, stats, history, servers")
	queues := must(insp.Queues())
	check("all queues known", hasAll(queues, "critical", "default", "low", "jobs", "crash", "batches"), "%v", queues)
	qi = must(insp.GetQueueInfo("jobs"))
	check("processed and failed counted", qi.Processed >= 10 && qi.Failed >= 5 && qi.ProcessedTotal >= qi.Processed,
		"processed %d (total %d), failed %d", qi.Processed, qi.ProcessedTotal, qi.Failed)
	hist := must(insp.History("jobs", 2))
	check("daily history", len(hist) == 2 && hist[0].Processed == qi.Processed, "today processed %d", hist[0].Processed)
	servers := must(insp.Servers())
	check("both servers of the worker reported", len(servers) == 2 && servers[0].PID == worker.Process.Pid,
		"%d servers", len(servers))

	// --- The crashed task comes back.
	fmt.Println("crash: recovered after the lease expired")
	wait := time.Until(killedAt.Add(80 * time.Second))
	recovered := waitFor(wait, 1, evFor(crashTask.ID, "done"))
	if len(recovered) == 1 {
		check("crash task recovered and retried by the other worker", recovered[0].Worker == "main" && recovered[0].Retry == 1,
			"after %.0fs, retry %d", float64(recovered[0].At-killedAt.UnixMilli())/1000, recovered[0].Retry)
	} else {
		check("crash task recovered", false, "state %s after %.0fs", state(insp, "crash", crashTask.ID), time.Since(killedAt).Seconds())
	}

	// --- Graceful shutdown hands an in-flight task back.
	fmt.Println("shutdown: SIGTERM requeues the in-flight task")
	last := must(client.Enqueue(asynq.NewTask("slow", []byte("in-flight")), asynq.Queue("jobs")))
	waitFor(10*time.Second, 1, evFor(last.ID, "start"))
	worker.Process.Signal(syscall.SIGTERM)
	worker.Wait()
	check("in-flight task back to pending", state(insp, "jobs", last.ID) == "pending", "state %s", state(insp, "jobs", last.ID))
	servers = must(insp.Servers())
	check("stopped servers deregistered", len(servers) == 0, "%d servers", len(servers))

	fmt.Printf("done in %.0fs: %d failed\n", time.Since(start).Seconds(), failures)
	if failures > 0 {
		os.Exit(1)
	}
}

func containsID(ts []*asynq.TaskInfo, id string) bool {
	for _, t := range ts {
		if t.ID == id {
			return true
		}
	}
	return false
}

func hasAll(have []string, want ...string) bool {
	set := map[string]bool{}
	for _, h := range have {
		set[h] = true
	}
	for _, w := range want {
		if !set[w] {
			return false
		}
	}
	return true
}

func times(es []event) []string {
	var out []string
	for _, e := range es {
		out = append(out, time.UnixMilli(e.At).Format("15:04:05.000"))
	}
	return out
}

func sortedBatch(p string) string {
	group, items, _ := strings.Cut(p, "=")
	parts := strings.Split(items, ",")
	sort.Strings(parts)
	return group + "=" + strings.Join(parts, ",")
}

func payloads(es []event) []string {
	var out []string
	for _, e := range es {
		out = append(out, e.Payload)
	}
	return out
}

func firstAt(es []event) int64 {
	if len(es) == 0 {
		return 0
	}
	return es[0].At
}
