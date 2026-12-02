package main

// The worker side: real asynq servers, run as a subprocess of the scenario
// (`app worker <role>`), so the scenario can kill one hard or stop it
// gracefully. Handlers append one JSON line per event to a file the scenario
// reads; the worker never touches Redis outside asynq.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hibiken/asynq"
)

const eventsPath = "/tmp/asynq-events.jsonl"

type event struct {
	Ev      string `json:"ev"`
	Type    string `json:"type"`
	ID      string `json:"id"`
	Queue   string `json:"queue"`
	Retry   int    `json:"retry"`
	Payload string `json:"payload"`
	Worker  string `json:"worker"`
	At      int64  `json:"at"` // unix milliseconds
}

var eventsMu sync.Mutex

func emit(ctx context.Context, ev string, t *asynq.Task, role string) {
	id, _ := asynq.GetTaskID(ctx)
	q, _ := asynq.GetQueueName(ctx)
	n, _ := asynq.GetRetryCount(ctx)
	line, _ := json.Marshal(event{ev, t.Type(), id, q, n, string(t.Payload()), role, time.Now().UnixMilli()})
	eventsMu.Lock()
	defer eventsMu.Unlock()
	f, err := os.OpenFile(eventsPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatalf("events file: %v", err)
	}
	f.Write(append(line, '\n'))
	f.Close()
}

// A file the scenario creates to let a task succeed from then on.
func allowed(name string) bool {
	_, err := os.Stat("/tmp/allow-" + name)
	return err == nil
}

func handlers(role string) *asynq.ServeMux {
	mux := asynq.NewServeMux()
	on := func(pattern string, fn func(ctx context.Context, t *asynq.Task) error) {
		mux.HandleFunc(pattern, func(ctx context.Context, t *asynq.Task) error {
			emit(ctx, "start", t, role)
			err := fn(ctx, t)
			if err != nil {
				emit(ctx, "error:"+err.Error(), t, role)
			} else {
				emit(ctx, "done", t, role)
			}
			return err
		})
	}

	// Plain work; writes a result the Inspector reads back.
	on("email:send", func(ctx context.Context, t *asynq.Task) error {
		_, err := t.ResultWriter().Write([]byte("sent:" + string(t.Payload())))
		return err
	})
	// Fails until its retry count reaches the number in its payload.
	on("flaky", func(ctx context.Context, t *asynq.Task) error {
		n, _ := asynq.GetRetryCount(ctx)
		var need int
		fmt.Sscan(string(t.Payload()), &need)
		if n < need {
			return fmt.Errorf("flaky failure %d", n)
		}
		return nil
	})
	// Fails until the scenario allows it.
	on("broken", func(ctx context.Context, t *asynq.Task) error {
		if allowed(string(t.Payload())) {
			return nil
		}
		return errors.New("broken: not allowed yet")
	})
	on("poison", func(ctx context.Context, t *asynq.Task) error {
		return fmt.Errorf("bad payload: %w", asynq.SkipRetry)
	})
	on("revoke", func(ctx context.Context, t *asynq.Task) error {
		return asynq.RevokeTask
	})
	// Blocks until its context ends: deadline, timeout, CancelProcessing or
	// shutdown.
	on("slow", func(ctx context.Context, t *asynq.Task) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Minute):
			return nil
		}
	})
	// Hangs on its first attempt (the scenario kills the worker then);
	// succeeds on any later one.
	on("crash", func(ctx context.Context, t *asynq.Task) error {
		if n, _ := asynq.GetRetryCount(ctx); n > 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Minute):
			return nil
		}
	})
	on("prio", func(ctx context.Context, t *asynq.Task) error { return nil })
	on("periodic", func(ctx context.Context, t *asynq.Task) error { return nil })
	on("batch", func(ctx context.Context, t *asynq.Task) error { return nil })
	return mux
}

func runWorker(role string) {
	opt := redisOpt()
	logger := asynq.LogLevel(asynq.WarnLevel)
	var servers []*asynq.Server

	switch role {
	case "crashy":
		// Only the crash queue: the scenario kills this process mid-task.
		servers = append(servers, asynq.NewServer(opt, asynq.Config{
			Concurrency: 1,
			Queues:      map[string]int{"crash": 1},
			LogLevel:    logger,
		}))
	case "main":
		// Strict priority on one worker, so the order is observable.
		servers = append(servers, asynq.NewServer(opt, asynq.Config{
			Concurrency:    1,
			Queues:         map[string]int{"critical": 6, "default": 3, "low": 1},
			StrictPriority: true,
			LogLevel:       logger,
		}))
		// Everything else, weighted, with fast retries and grouping.
		servers = append(servers, asynq.NewServer(opt, asynq.Config{
			Concurrency:              8,
			Queues:                   map[string]int{"jobs": 5, "crash": 1, "batches": 1},
			RetryDelayFunc:           func(n int, err error, t *asynq.Task) time.Duration { return time.Duration(n+1) * time.Second },
			DelayedTaskCheckInterval: 500 * time.Millisecond,
			TaskCheckInterval:        200 * time.Millisecond,
			ShutdownTimeout:          time.Second,
			GroupGracePeriod:         5 * time.Second,
			GroupMaxSize:             3,
			GroupAggregator: asynq.GroupAggregatorFunc(func(group string, tasks []*asynq.Task) *asynq.Task {
				parts := make([]string, len(tasks))
				for i, t := range tasks {
					parts[i] = string(t.Payload())
				}
				return asynq.NewTask("batch", []byte(group+"="+strings.Join(parts, ",")))
			}),
			JanitorInterval: time.Second,
			LogLevel:        logger,
		}))
	default:
		log.Fatalf("unknown worker role %q", role)
	}

	for _, s := range servers {
		if err := s.Start(handlers(role)); err != nil {
			log.Fatalf("start server: %v", err)
		}
	}
	fmt.Printf("worker %s up (pid %d)\n", role, os.Getpid())

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	for _, s := range servers {
		s.Shutdown()
	}
	fmt.Printf("worker %s shut down\n", role)
}
