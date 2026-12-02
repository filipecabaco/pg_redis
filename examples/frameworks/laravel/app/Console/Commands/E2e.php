<?php

namespace App\Console\Commands;

use App\Events\OrderQueued;
use App\Events\OrderShipped;
use App\Jobs\BatchJob;
use App\Jobs\DoomedJob;
use App\Jobs\FlakyJob;
use App\Jobs\FunnelJob;
use App\Jobs\HzFailJob;
use App\Jobs\HzJob;
use App\Jobs\HzSilentJob;
use App\Jobs\OverlapJob;
use App\Jobs\RecordJob;
use App\Jobs\SlowJob;
use App\Jobs\ThrottledJob;
use App\Jobs\UniqueJob;
use App\Support\Probe;
use GuzzleHttp\Cookie\CookieJar;
use Illuminate\Bus\Batch;
use Illuminate\Console\Command;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Http;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Facades\RateLimiter;
use Illuminate\Support\Facades\Redis;
use Illuminate\Support\Facades\Schema;
use Symfony\Component\Process\Process;
use Throwable;

/**
 * The scenario: Laravel's cache, locks, rate limiters, sessions and
 * broadcasting, then jobs through `queue:work` workers (priorities, delays,
 * retries, failures, a worker killed mid-job, uniqueness, overlap, batches,
 * chains), then the same through Horizon with its dashboard API read back
 * over HTTP. Every check prints a line; any failure exits non-zero.
 */
class E2e extends Command
{
    protected $signature = 'e2e';

    private const BASE = 'http://127.0.0.1:8000';

    private int $failures = 0;

    /** @var array<string, Process> */
    private array $processes = [];

    public function handle(): int
    {
        $started = microtime(true);

        try {
            $this->setUp();
            $this->section('cache', fn () => $this->cache());
            $this->section('locks and limiters', fn () => $this->locksAndLimiters());
            $this->section('sessions over HTTP', fn () => $this->sessions());
            $this->section('queue:work', fn () => $this->queueWork());
            $this->section('horizon', fn () => $this->horizon());
        } finally {
            foreach ($this->processes as $process) {
                if ($process->isRunning()) {
                    $process->signal(SIGKILL);
                }
            }
        }

        $elapsed = round(microtime(true) - $started, 1);
        $this->line(sprintf('%s in %ss', $this->failures === 0 ? 'all checks passed' : "{$this->failures} check(s) failed", $elapsed));

        return $this->failures === 0 ? 0 : 1;
    }

    private function section(string $name, callable $body): void
    {
        $this->line("== {$name}");

        try {
            $body();
        } catch (Throwable $e) {
            $this->check("{$name} ran to the end", false, get_class($e).': '.$e->getMessage().' at '.$e->getFile().':'.$e->getLine());
        }
    }

    private function check(string $name, bool $ok, mixed $detail = ''): bool
    {
        if (! $ok) {
            $this->failures++;
        }

        $detail = is_string($detail) ? $detail : json_encode($detail);
        $this->line(($ok ? '  ok   ' : '  FAIL ').$name.(! $ok && $detail !== '' ? "  ({$detail})" : ''));

        return $ok;
    }

    private function waitUntil(callable $condition, float $seconds, float $interval = 0.1): bool
    {
        $deadline = microtime(true) + $seconds;

        do {
            if ($condition()) {
                return true;
            }
            usleep((int) ($interval * 1_000_000));
        } while (microtime(true) < $deadline);

        return (bool) $condition();
    }

    /** Starts `php artisan ...` with its output in storage/logs/<name>.log. */
    private function artisan(string $name, string $command): Process
    {
        $log = storage_path("logs/{$name}.log");
        $process = Process::fromShellCommandline("exec php artisan {$command} >> {$log} 2>&1", base_path(), null, null, null);
        $process->start();

        return $this->processes[$name] = $process;
    }

    private function tail(string $name): string
    {
        $log = storage_path("logs/{$name}.log");

        return is_file($log) ? implode(' | ', array_slice(file($log, FILE_IGNORE_NEW_LINES), -6)) : '';
    }

    private function setUp(): void
    {
        @unlink(database_path('e2e.sqlite'));
        touch(database_path('e2e.sqlite'));
        DB::purge('sqlite');

        Schema::create('events', function (Blueprint $t) {
            $t->id();
            $t->string('kind');
            $t->string('name');
            $t->text('data')->nullable();
            $t->integer('pid');
            $t->double('at');
        });

        Schema::create('failed_jobs', function (Blueprint $t) {
            $t->id();
            $t->string('uuid')->unique();
            $t->text('connection');
            $t->text('queue');
            $t->longText('payload');
            $t->longText('exception');
            $t->timestamp('failed_at')->useCurrent();
        });

        Schema::create('job_batches', function (Blueprint $t) {
            $t->string('id')->primary();
            $t->string('name');
            $t->integer('total_jobs');
            $t->integer('pending_jobs');
            $t->integer('failed_jobs');
            $t->longText('failed_job_ids');
            $t->mediumText('options')->nullable();
            $t->integer('cancelled_at')->nullable();
            $t->integer('created_at');
            $t->integer('finished_at')->nullable();
        });

        $this->waitUntil(fn () => rescue(fn () => (bool) Redis::connection()->ping(), false, false), 10, 0.2);
    }

    // ---------------------------------------------------------------- cache

    private function cache(): void
    {
        $store = Cache::store('redis');
        $redis = $store->getStore()->connection();
        $prefix = $store->getStore()->getPrefix();

        $store->put('stale', 'x', 60);
        $store->flush();
        $this->check('flush empties the store', $store->get('stale') === null);

        $store->put('greeting', 'hello', 60);
        $ttl = $redis->ttl($prefix.'greeting');
        $this->check('put/get round-trips, with the TTL on the key', $store->get('greeting') === 'hello' && $ttl > 0 && $ttl <= 60, compact('ttl'));

        $this->check('add refuses an existing key', $store->add('greeting', 'other', 60) === false && $store->get('greeting') === 'hello');
        $this->check('add stores a missing key', $store->add('fresh', 'v', 60) === true && $store->get('fresh') === 'v');

        $calls = 0;
        $compute = function () use (&$calls) {
            $calls++;

            return ['computed' => true];
        };
        $first = $store->remember('report', 60, $compute);
        $second = $store->remember('report', 60, $compute);
        $this->check('remember computes once', $calls === 1 && $first === $second && $second === ['computed' => true], compact('calls'));

        $store->forever('visits', 10);
        $store->increment('visits');
        $store->increment('visits', 5);
        $store->decrement('visits', 2);
        $this->check('increment/decrement', (int) $store->get('visits') === 14, $store->get('visits'));
        $this->check('forever leaves no TTL', $redis->ttl($prefix.'visits') === -1);

        $store->putMany(['a' => 1, 'b' => [2, 3]], 60);
        $many = $store->many(['a', 'b', 'missing']);
        // Numbers are stored raw (so INCRBY works on them) and read back as strings.
        $this->check('putMany/many', $many === ['a' => '1', 'b' => [2, 3], 'missing' => null], $many);

        $this->check('pull reads and deletes', $store->pull('fresh') === 'v' && ! $store->has('fresh'));
        $this->check('forget deletes', $store->forget('greeting') && $store->missing('greeting'));

        $store->put('short', 'v', 5);
        $store->touch('short', 300);
        $this->check('touch extends the TTL', $redis->ttl($prefix.'short') > 60);

        $store->put('expiring', 'v', 1);
        usleep(1_200_000);
        $this->check('an item expires after its TTL', $store->get('expiring') === null);

        // Tags: an item is reachable through the tags it was stored with, and
        // flushing any one of them drops it.
        $store->tags(['people', 'artists'])->put('john', 'John', 60);
        $store->tags(['people', 'authors'])->put('anne', 'Anne', 60);
        $store->tags(['people', 'authors'])->forever('mary', 'Mary');
        $store->tags(['people', 'authors'])->increment('count', 3);
        $this->check('tagged put/get', $store->tags(['people', 'artists'])->get('john') === 'John' && $store->tags(['people', 'authors'])->get('anne') === 'Anne');
        $this->check('tagged increment', (int) $store->tags(['people', 'authors'])->get('count') === 3);
        $store->tags('authors')->flush();
        $this->check('flushing a tag drops its items only', $store->tags(['people', 'authors'])->get('anne') === null
            && $store->tags(['people', 'authors'])->get('mary') === null
            && $store->tags(['people', 'artists'])->get('john') === 'John');
        $store->tags('people')->flush();
        $this->check('flushing the shared tag drops the rest', $store->tags(['people', 'artists'])->get('john') === null);

        $store->tags(['stale-tag'])->put('soon', 'v', 1);
        usleep(1_100_000);
        $status = Artisan::call('cache:prune-stale-tags', ['store' => 'redis']);
        $this->check('cache:prune-stale-tags runs', $status === 0, Artisan::output());
    }

    // ------------------------------------------------------ locks, limiters

    private function locksAndLimiters(): void
    {
        $lock = Cache::lock('invoice', 10);
        $this->check('a lock is acquired', $lock->get() === true);
        $this->check('a second owner cannot take it', Cache::lock('invoice', 10)->get() === false);
        $this->check('the lock reports itself locked', Cache::lock('invoice')->isLocked());
        $this->check('another owner cannot release it', Cache::lock('invoice', 10)->release() === false);
        $this->check('refresh extends it', $lock->refresh(30) === true);
        $restored = Cache::restoreLock('invoice', $lock->owner());
        $this->check('a restored lock (same owner) releases it', $restored->release() === true && Cache::lock('invoice', 10)->get() === true);
        Cache::lock('invoice')->forceRelease();
        $this->check('forceRelease frees it', ! Cache::lock('invoice')->isLocked());

        Cache::lock('nightly', 1)->get();
        $t = microtime(true);
        $got = Cache::lock('nightly', 5)->block(4, fn () => 'done');
        $waited = microtime(true) - $t;
        $this->check('block waits for the holder\'s lock to expire', $got === 'done' && $waited > 0.3, ['waited' => round($waited, 2)]);

        $value = Cache::lock('closure', 10)->get(fn () => 'inside');
        $this->check('get(callback) runs and releases', $value === 'inside' && ! Cache::lock('closure')->isLocked());

        $ran = Cache::withoutOverlapping('sync-users', fn () => 'synced');
        $this->check('Cache::withoutOverlapping runs the callback', $ran === 'synced');

        // Cache::funnel: concurrency limits through cache locks.
        $inner = null;
        Cache::funnel('imports')->limit(1)->block(0)->then(function () use (&$inner) {
            $inner = Cache::funnel('imports')->limit(1)->block(0)->then(fn () => 'acquired', fn () => 'limited');
        });
        $this->check('Cache::funnel limits concurrency', $inner === 'limited', $inner);

        // RateLimiter (cache-backed): three attempts a minute.
        $results = [];
        for ($i = 0; $i < 4; $i++) {
            $results[] = RateLimiter::attempt('send-message:7', 3, fn () => true, 60);
        }
        $this->check('RateLimiter::attempt allows 3 of 4', $results === [true, true, true, false], $results);
        $this->check('RateLimiter reports the limit', RateLimiter::tooManyAttempts('send-message:7', 3)
            && RateLimiter::remaining('send-message:7', 3) === 0
            && RateLimiter::availableIn('send-message:7') > 0);
        RateLimiter::clear('send-message:7');
        $this->check('RateLimiter::clear resets it', RateLimiter::remaining('send-message:7', 3) === 3);

        // Redis::throttle: a duration limiter in a Lua script.
        $outcomes = [];
        for ($i = 0; $i < 5; $i++) {
            $outcomes[] = Redis::throttle('api:7')->allow(3)->every(10)->block(0)->then(fn () => 'ok', fn () => 'limited');
        }
        $this->check('Redis::throttle allows 3 of 5', $outcomes === ['ok', 'ok', 'ok', 'limited', 'limited'], $outcomes);

        // Redis::funnel: a concurrency limiter in a Lua script.
        $nested = [];
        Redis::funnel('pdf')->limit(2)->block(0)->then(function () use (&$nested) {
            Redis::funnel('pdf')->limit(2)->block(0)->then(function () use (&$nested) {
                $nested[] = 'second';
                $nested[] = Redis::funnel('pdf')->limit(2)->block(0)->then(fn () => 'third', fn () => 'limited');
            });
        });
        $after = Redis::funnel('pdf')->limit(2)->block(0)->then(fn () => 'free', fn () => 'limited');
        $this->check('Redis::funnel holds 2 slots, refuses a third', $nested === ['second', 'limited'], $nested);
        $this->check('Redis::funnel frees its slots', $after === 'free');
    }

    // --------------------------------------------------------------- sessions

    private function sessions(): void
    {
        $this->artisan('serve', 'serve --host=127.0.0.1 --port=8000 --no-reload');
        $up = $this->waitUntil(fn () => rescue(fn () => Http::timeout(2)->get(self::BASE.'/visits')->ok(), false, false), 15, 0.2);
        if (! $this->check('the app serves HTTP', $up, $this->tail('serve'))) {
            return;
        }

        $jar = new CookieJar;
        $counts = [];
        for ($i = 0; $i < 3; $i++) {
            $response = Http::withOptions(['cookies' => $jar])->get(self::BASE.'/visits')->json();
            $counts[] = $response['count'];
            $id = $response['id'];
        }
        $this->check('a session counts visits across requests', $counts === [1, 2, 3], $counts);

        $stored = Cache::store('redis')->get($id);
        $this->check('the session lives in Redis', is_string($stored) && str_contains($stored, 'count'), $stored);

        $other = Http::withOptions(['cookies' => new CookieJar])->get(self::BASE.'/visits')->json();
        $this->check('another client gets its own session', $other['count'] === 1 && $other['id'] !== $id);

        $logout = Http::withOptions(['cookies' => $jar])->get(self::BASE.'/logout')->json();
        $this->check('invalidate deletes the old session', $logout['old'] === $id && Cache::store('redis')->get($id) === null);
        $again = Http::withOptions(['cookies' => $jar])->get(self::BASE.'/visits')->json();
        $this->check('and starts a new one', $again['count'] === 1);
    }

    // -------------------------------------------------------------- queue:work

    private function ran(string $name): int
    {
        return Probe::rows('ran', $name)->count();
    }

    private function queueWork(): void
    {
        $queue = Queue::connection('redis');

        // Broadcasting: one listener per channel style, as an Echo server.
        $this->artisan('listen-sub', 'e2e:listen subscribe orders 2');
        $this->artisan('listen-psub', "e2e:listen psubscribe 'private-orders.*' 2");
        $subscribed = $this->waitUntil(function () {
            $numsub = Redis::connection()->client()->rawCommand('PUBSUB', 'NUMSUB', 'e2e_database_orders');
            $numpat = Redis::connection()->client()->rawCommand('PUBSUB', 'NUMPAT');

            return ($numsub[1] ?? 0) >= 1 && $numpat >= 1;
        }, 15, 0.2);
        $this->check('two listeners subscribed (channel and pattern)', $subscribed, $this->tail('listen-sub').' '.$this->tail('listen-psub'));
        event(new OrderShipped(42));

        // Before any worker: three queues, interleaved, plus a bulk push and
        // a unique job dispatched three times.
        foreach (['low-1' => 'low', 'default-1' => 'default', 'high-1' => 'high', 'low-2' => 'low', 'default-2' => 'default', 'high-2' => 'high'] as $label => $name) {
            RecordJob::dispatch($label)->onQueue($name);
        }
        Queue::bulk([new RecordJob('bulk-1'), new RecordJob('bulk-2'), new RecordJob('bulk-3')], '', 'default');
        $before = $queue->size('default');
        UniqueJob::dispatch('42');
        UniqueJob::dispatch('42');
        UniqueJob::dispatch('42');
        UniqueJob::dispatch('43');
        $this->check('a unique job is queued once while pending', $queue->size('default') - $before === 2, ['added' => $queue->size('default') - $before]);
        $this->check('queue sizes', $queue->size('high') === 2 && $queue->size('low') === 2 && $queue->size('default') === 7,
            ['high' => $queue->size('high'), 'default' => $queue->size('default'), 'low' => $queue->size('low')]);
        $this->check('pendingJobs lists the payloads', $queue->pendingJobs('high')->count() === 2);
        $this->check('totalSize counts across every queue (KEYS queues:*)', $queue->totalSize() === 11 && $queue->allPendingJobs()->count() === 11, ['total' => $queue->totalSize()]);

        // One worker drains them in queue priority order.
        $this->artisan('worker-1', 'queue:work redis --queue=high,default,low --sleep=0.2 --timeout=30');
        $done = $this->waitUntil(fn () => $this->ran('low-%') === 2 && $this->ran('bulk-%') === 3 && $this->ran('unique:%') === 2, 20);
        $order = Probe::rows('ran')->pluck('name')->filter(fn ($n) => preg_match('/^(high|default|low)-\d$/', $n))->values()->all();
        $this->check('a worker ran every job', $done, $this->tail('worker-1'));
        $this->check('queues are served in priority order', $order === ['high-1', 'high-2', 'default-1', 'default-2', 'low-1', 'low-2'], $order);
        $this->check('bulk-pushed jobs ran', $this->ran('bulk-%') === 3);

        // A second worker, then the rest of the scenario.
        $this->artisan('worker-2', 'queue:work redis --queue=high,default,low --sleep=0.2 --timeout=30');
        $this->artisan('worker-fragile', 'queue:work redis-short --queue=fragile --sleep=0.2 --timeout=0');

        SlowJob::dispatch()->onConnection('redis-short')->onQueue('fragile');
        $t0 = microtime(true);
        RecordJob::dispatch('delayed')->delay(2);
        $this->check('a delayed job waits in the delayed set', $queue->delayedSize('default') >= 1, ['delayed' => $queue->delayedSize('default')]);
        FlakyJob::dispatch();
        DoomedJob::dispatch();
        OverlapJob::dispatch('a');
        OverlapJob::dispatch('b');
        foreach (range(1, 6) as $n) {
            ThrottledJob::dispatch($n);
        }
        FunnelJob::dispatch(1);
        FunnelJob::dispatch(2);
        event(new OrderQueued(7));
        $batch = Bus::batch([new BatchJob(1), new BatchJob(2), new BatchJob(3)])
            ->name('e2e-import')
            ->then(fn (Batch $batch) => Probe::record('batch', 'then', ['id' => $batch->id]))
            ->finally(fn (Batch $batch) => Probe::record('batch', 'finally', ['id' => $batch->id]))
            ->dispatch();
        Bus::chain([new RecordJob('chain-1'), new RecordJob('chain-2'), new RecordJob('chain-3')])->dispatch();

        // Kill the worker holding the slow job: it stays reserved until
        // retry_after, then another worker takes it again.
        $started = $this->waitUntil(fn () => Probe::rows('start', 'slow')->count() >= 1, 15);
        $this->check('the slow job started', $started, $this->tail('worker-fragile'));
        $reserved = Queue::connection('redis-short')->reservedSize('fragile');
        $this->check('it is in the reserved set', $reserved === 1, compact('reserved'));
        $this->processes['worker-fragile']->signal(SIGKILL);
        $this->artisan('worker-fragile-2', 'queue:work redis-short --queue=fragile --sleep=0.2 --timeout=0');

        $delayed = $this->waitUntil(fn () => $this->ran('delayed') === 1, 10);
        $at = Probe::rows('ran', 'delayed')->first()?->at;
        // Laravel's availability times are whole seconds.
        $this->check('the delayed job ran after its delay', $delayed && $at >= floor($t0) + 2, ['after' => $at ? round($at - $t0, 2) : null]);

        $this->waitUntil(fn () => $this->ran('flaky') === 1, 15);
        $attempts = Probe::rows('attempt', 'flaky');
        $this->check('a flaky job succeeds on its third try', $this->ran('flaky') === 1 && $attempts->count() === 3, ['attempts' => $attempts->count()]);
        // A 1 s backoff makes the job due at the next whole second after the
        // failure: Laravel keeps delayed jobs scored by Unix seconds.
        $backedOff = $attempts->count() === 3 && $attempts[1]->at >= floor($attempts[0]->at) + 1 && $attempts[2]->at >= floor($attempts[1]->at) + 1;
        $this->check('retries wait for the backoff', $backedOff, $attempts->pluck('at'));

        $this->waitUntil(fn () => Probe::rows('failed', 'doomed')->count() === 1, 10);
        $this->check('a job out of tries is failed, failed() called', Probe::rows('attempt', 'doomed')->count() === 2 && Probe::rows('failed', 'doomed')->count() === 1);
        $this->check('it is in failed_jobs', DB::table('failed_jobs')->count() === 1);
        Cache::forever('doomed:fixed', true);
        Artisan::call('queue:retry', ['id' => ['all']]);
        $this->check('queue:retry runs it again, and it succeeds', $this->waitUntil(fn () => $this->ran('doomed') === 1, 10) && DB::table('failed_jobs')->count() === 0);

        $this->waitUntil(fn () => Probe::rows('end', 'overlap')->count() === 2, 20);
        $starts = Probe::rows('start', 'overlap');
        $ends = Probe::rows('end', 'overlap');
        $this->check('WithoutOverlapping: both ran, one after the other', $ends->count() === 2 && $starts->last()->at >= $ends->first()->at,
            ['starts' => $starts->count(), 'ends' => $ends->count()]);
        $this->check('WithoutOverlapping released the second', $starts->max(fn ($r) => $r->data['attempt']) > 1);

        $this->waitUntil(fn () => Probe::rows('end', 'funnel')->count() === 2, 20);
        $fs = Probe::rows('start', 'funnel');
        $fe = Probe::rows('end', 'funnel');
        $this->check('Redis::funnel in jobs: one at a time', $fe->count() === 2 && $fs->last()->at >= $fe->first()->at, ['starts' => $fs->count(), 'ends' => $fe->count()]);

        $this->waitUntil(fn () => $this->ran('throttled') === 6, 20);
        $runs = Probe::rows('ran', 'throttled');
        $span = $runs->count() ? $runs->last()->at - $runs->first()->at : 0;
        $this->check('RateLimitedWithRedis: all 6 ran, spread over the limit', $runs->count() === 6 && $span >= 1.0 && $runs->max(fn ($r) => $r->data['attempt']) > 1,
            ['ran' => $runs->count(), 'span' => round($span, 2)]);

        $finished = $this->waitUntil(fn () => Bus::findBatch($batch->id)?->finished(), 10);
        $found = Bus::findBatch($batch->id);
        $this->check('a batch finishes with every job processed', $finished && $found->processedJobs() === 3 && $found->failedJobs === 0);
        $this->check('its then and finally callbacks ran', $this->waitUntil(fn () => Probe::rows('batch')->count() === 2, 5));

        $this->waitUntil(fn () => $this->ran('chain-%') === 3, 10);
        $chain = Probe::rows('ran', 'chain-%')->pluck('name')->all();
        $this->check('a chain runs in order', $chain === ['chain-1', 'chain-2', 'chain-3'], $chain);

        // Uniqueness ends when the job is processed.
        UniqueJob::dispatch('42');
        $this->check('a unique job can be queued again once processed', $this->waitUntil(fn () => $this->ran('unique:42') === 2, 10));

        // Broadcasts, now and from the worker.
        $this->waitUntil(fn () => Probe::rows('broadcast')->count() === 4, 10);
        $sub = Probe::rows('broadcast', 'subscribe');
        $psub = Probe::rows('broadcast', 'psubscribe');
        $this->check('the channel listener got both broadcasts', $sub->pluck('data.message.data.via')->sort()->values()->all() === ['now', 'queue']
            && $sub->every(fn ($r) => $r->data['message']['event'] === 'order.shipped'), $sub->pluck('data'));
        $this->check('the pattern listener got both private channels', $psub->pluck('data.message.data.orderId')->sort()->values()->all() === [7, 42], $psub->pluck('data'));

        // Killed mid-job: retried after retry_after by the second worker.
        $this->waitUntil(fn () => $this->ran('slow') === 1, 15);
        $slowStarts = Probe::rows('start', 'slow');
        $this->check('the job a killed worker held runs again', $this->ran('slow') === 1 && $slowStarts->count() === 2 && $slowStarts[1]->data['attempt'] === 2,
            ['starts' => $slowStarts->count(), 'tail' => $this->tail('worker-fragile-2')]);
        $this->check('only after retry_after', $slowStarts->count() === 2 && $slowStarts[1]->at - $slowStarts[0]->at >= 3.5,
            ['after' => $slowStarts->count() === 2 ? round($slowStarts[1]->at - $slowStarts[0]->at, 2) : null]);
        $this->check('nothing left reserved', Queue::connection('redis-short')->size('fragile') === 0);

        // Pausing a queue.
        Artisan::call('queue:pause', ['queue' => 'redis:low']);
        // A worker reads the pause flags once per loop, before it pops: let
        // a loop that began before the pause finish first.
        usleep(500_000);
        RecordJob::dispatch('while-paused')->onQueue('low');
        usleep(1_500_000);
        $this->check('a paused queue is not served', $this->ran('while-paused') === 0);
        Artisan::call('queue:resume', ['queue' => 'redis:low']);
        $this->check('a resumed queue is served', $this->waitUntil(fn () => $this->ran('while-paused') === 1, 10));

        // Monitoring and clearing a queue nobody serves.
        foreach (range(1, 3) as $n) {
            RecordJob::dispatch("scratch-{$n}")->onQueue('scratch');
        }
        Artisan::call('queue:monitor', ['queues' => 'redis:scratch', '--json' => true]);
        $monitor = json_decode(Artisan::output(), true);
        $this->check('queue:monitor reports the size', ($monitor[0]['size'] ?? null) === 3, $monitor);
        Artisan::call('queue:clear', ['connection' => 'redis', '--queue' => 'scratch']);
        $this->check('queue:clear empties it', $queue->size('scratch') === 0);

        // queue:restart: every worker finishes its job and exits.
        Artisan::call('queue:restart');
        $stopped = $this->waitUntil(fn () => ! $this->processes['worker-1']->isRunning() && ! $this->processes['worker-2']->isRunning() && ! $this->processes['worker-fragile-2']->isRunning(), 15);
        $this->check('queue:restart stops the workers', $stopped);
        $this->check('the listeners left after their broadcasts', $this->waitUntil(fn () => ! $this->processes['listen-sub']->isRunning() && ! $this->processes['listen-psub']->isRunning(), 5),
            ['subscribe' => $this->processes['listen-sub']->isRunning(), 'psubscribe' => $this->processes['listen-psub']->isRunning()]);
    }

    // ----------------------------------------------------------------- horizon

    private function api(string $method, string $path, array $body = []): mixed
    {
        static $jar;
        $jar ??= new CookieJar;

        $request = Http::withOptions(['cookies' => $jar])->acceptJson()->timeout(10);
        $xsrf = $jar->getCookieByName('XSRF-TOKEN');
        if ($xsrf) {
            $request = $request->withHeaders(['X-XSRF-TOKEN' => urldecode($xsrf->getValue())]);
        }

        $response = $request->send($method, self::BASE.'/horizon/api'.$path, $body ? ['json' => $body] : []);
        if (! $response->successful()) {
            throw new \RuntimeException("{$method} {$path}: HTTP {$response->status()} ".substr($response->body(), 0, 300));
        }

        return $response->json();
    }

    private function horizon(): void
    {
        $horizon = $this->artisan('horizon', 'horizon');

        $running = $this->waitUntil(function () {
            $masters = rescue(fn () => $this->api('GET', '/masters'), [], false);
            $supervisors = collect($masters)->flatMap(fn ($m) => $m['supervisors'] ?? [])->where('status', 'running');

            return $supervisors->count() === 2;
        }, 20, 0.3);
        $this->check('horizon starts both supervisors', $running, $this->tail('horizon'));
        if (! $running) {
            return;
        }

        $stats = $this->api('GET', '/stats');
        $this->check('stats: running', $stats['status'] === 'running', $stats['status']);
        Artisan::call('horizon:status');
        $this->check('horizon:status says running', str_contains(Artisan::output(), 'running'), Artisan::output());

        // Watch a tag: the dashboard dispatches a MonitorTag job.
        $this->api('POST', '/monitoring', ['tag' => 'customer:7']);
        $watched = $this->waitUntil(fn () => collect($this->api('GET', '/monitoring'))->pluck('tag')->contains('customer:7'), 10, 0.3);
        $this->check('a tag is monitored (POST /monitoring)', $watched, $this->api('GET', '/monitoring'));

        // Load the auto-balanced queue so its pool grows.
        foreach (range(1, 24) as $n) {
            HzJob::dispatch("hz-bulk-{$n}", 300)->onQueue('hz-emails');
        }
        foreach (range(1, 3) as $n) {
            HzJob::dispatch("hz-tagged-{$n}", 0, ['customer:7'])->onQueue('hz-notify');
        }
        HzFailJob::dispatch()->onQueue('hz-notify');
        HzSilentJob::dispatch()->onQueue('hz-notify');
        $batch = Bus::batch([new BatchJob(10), new BatchJob(11)])->name('hz-batch')->onQueue('hz-emails')->dispatch();

        $peak = 0;
        $done = $this->waitUntil(function () use (&$peak) {
            $masters = $this->api('GET', '/masters');
            foreach (collect($masters)->flatMap(fn ($m) => $m['supervisors']) as $supervisor) {
                $peak = max($peak, $supervisor['processes']['redis:hz-emails'] ?? 0);
            }

            return $this->ran('hz-bulk-%') === 24;
        }, 30, 0.5);
        $pids = Probe::rows('ran', 'hz-bulk-%')->pluck('pid')->unique()->count();
        $this->check('Horizon ran every job', $done && $this->ran('hz-tagged-%') === 3 && $this->ran('hz-silent') === 1);
        $this->check('auto balancing grew the busy queue\'s pool', $peak >= 2 && $pids >= 2, compact('peak', 'pids'));

        $notify = collect($this->api('GET', '/masters'))->flatMap(fn ($m) => $m['supervisors'])->first(fn ($s) => str_ends_with($s['name'], ':supervisor-notify'));
        $this->check('the simple supervisor runs its 2 processes', array_sum($notify['processes'] ?? []) === 2, $notify['processes'] ?? null);

        $tagged = $this->api('GET', '/monitoring/'.rawurlencode('customer:7').'?tag='.rawurlencode('customer:7'));
        $this->check('the monitored tag lists its jobs', ($tagged['total'] ?? 0) === 3, ['total' => $tagged['total'] ?? null]);

        $completed = $this->api('GET', '/jobs/completed');
        $names = collect($completed['jobs'])->pluck('name');
        $this->check('completed jobs are listed', $names->contains(HzJob::class) && $completed['total'] >= 27, ['total' => $completed['total']]);
        $this->check('a silenced job is listed apart', ! $names->contains(HzSilentJob::class)
            && collect($this->api('GET', '/jobs/silenced')['jobs'])->pluck('name')->contains(HzSilentJob::class));
        $first = collect($completed['jobs'])->firstWhere('name', HzJob::class);
        $one = $this->api('GET', '/jobs/'.$first['id']);
        $this->check('a job is read by id, with its tags', ($one['status'] ?? null) === 'completed' && in_array('hz', $one['payload']['tags'] ?? []), $one['status'] ?? null);

        // Horizon's listeners see every worker on its queue driver, so the
        // job that failed under queue:work earlier is listed too.
        $failed = $this->api('GET', '/jobs/failed');
        $failedNames = collect($failed['jobs'])->pluck('name');
        $failedJob = collect($failed['jobs'])->firstWhere('name', HzFailJob::class);
        $this->check('the failed jobs are listed', $failedJob !== null && $failedNames->contains(DoomedJob::class) && $failed['total'] === 2, $failedNames);
        $this->check('a failed job is read by id, with its exception', str_contains($this->api('GET', '/jobs/failed/'.$failedJob['id'])['exception'] ?? '', 'horizon job failed'));

        $stats = $this->api('GET', '/stats');
        $this->check('stats count the recent and failed jobs', $stats['failedJobs'] === 2 && $stats['recentJobs'] >= 30 && $stats['processes'] >= 3,
            ['failed' => $stats['failedJobs'], 'recent' => $stats['recentJobs'], 'processes' => $stats['processes']]);

        $workload = collect($this->api('GET', '/workload'));
        $this->check('workload lists every queue', $workload->pluck('name')->intersect(['default', 'hz-emails', 'hz-notify'])->count() === 3, $workload->pluck('name'));

        $batches = $this->api('GET', '/batches');
        $this->check('the batch is listed', collect($batches['batches'])->pluck('id')->contains($batch->id)
            && $this->api('GET', '/batches/'.$batch->id)['batch']['processedJobs'] === 2);

        // Retry the failed job from the dashboard, once its bug is fixed.
        Cache::forever('hz:fixed', true);
        $this->api('POST', '/jobs/retry/'.$failedJob['id']);
        $retried = $this->waitUntil(fn () => $this->ran('hz-fail') === 1, 10, 0.3);
        $this->check('a failed job is retried from the dashboard', $retried);
        $this->waitUntil(fn () => ($this->api('GET', '/jobs/failed/'.$failedJob['id'])['retried_by'][0]['status'] ?? null) === 'completed', 5, 0.3);
        $detail = $this->api('GET', '/jobs/failed/'.$failedJob['id']);
        $this->check('the failed job records its retry', ($detail['retried_by'][0]['status'] ?? null) === 'completed', $detail['retried_by'] ?? null);

        // Metrics: measured as jobs run, snapshotted by horizon:snapshot.
        Artisan::call('horizon:snapshot');
        $this->check('job metrics list the measured classes', collect($this->api('GET', '/metrics/jobs'))->contains(HzJob::class), $this->api('GET', '/metrics/jobs'));
        $snapshots = $this->api('GET', '/metrics/jobs/'.rawurlencode(HzJob::class));
        $this->check('a job snapshot has its throughput', count($snapshots) >= 1 && ($snapshots[0]['throughput'] ?? 0) >= 27, $snapshots);
        $this->check('queue metrics list the queues', collect($this->api('GET', '/metrics/queues'))->contains('hz-emails'));
        $queueSnap = $this->api('GET', '/metrics/queues/hz-emails');
        $this->check('a queue snapshot has its throughput', count($queueSnap) >= 1 && ($queueSnap[0]['throughput'] ?? 0) >= 24, $queueSnap);
        $stats = $this->api('GET', '/stats');
        $this->check('stats name the busiest queue', ($stats['queueWithMaxThroughput'] ?? null) !== null, $stats['queueWithMaxThroughput'] ?? null);

        // horizon:purge records the master's orphaned processes (none here)
        // and kills nothing that Horizon owns.
        $status = Artisan::call('horizon:purge');
        $this->check('horizon:purge leaves Horizon\'s own processes alone', $status === 0 && $horizon->isRunning()
            && $this->api('GET', '/stats')['processes'] >= 3, Artisan::output());

        // Pause, clear a queue, continue.
        Artisan::call('horizon:pause');
        $paused = $this->waitUntil(fn () => $this->api('GET', '/stats')['status'] === 'paused', 10, 0.3);
        $this->check('horizon:pause pauses it', $paused);
        HzJob::dispatch('hz-while-paused')->onQueue('hz-notify');
        foreach (range(1, 3) as $n) {
            HzJob::dispatch("hz-cleared-{$n}")->onQueue('hz-emails');
        }
        $pending = $this->api('GET', '/jobs/pending');
        $this->check('pending jobs are listed', $pending['total'] >= 4, ['total' => $pending['total']]);
        usleep(1_500_000);
        $this->check('nothing runs while paused', $this->ran('hz-while-paused') === 0 && $this->ran('hz-cleared-%') === 0);
        Artisan::call('horizon:clear', ['connection' => 'redis', '--queue' => 'hz-emails', '--force' => true]);
        $this->check('horizon:clear empties a queue', Queue::connection('redis')->size('hz-emails') === 0, Artisan::output());
        Artisan::call('horizon:continue');
        $this->check('horizon:continue resumes it', $this->waitUntil(fn () => $this->ran('hz-while-paused') === 1, 10, 0.3));
        $this->check('cleared jobs never ran', $this->ran('hz-cleared-%') === 0);

        // Forget the failed job; stop monitoring the tag.
        Artisan::call('horizon:forget', ['id' => $failedJob['id']]);
        $left = collect($this->api('GET', '/jobs/failed')['jobs'])->pluck('id');
        $this->check('horizon:forget drops a failed job', ! $left->contains($failedJob['id']) && $left->count() === 1, $left);
        $this->api('DELETE', '/monitoring/'.rawurlencode('customer:7'));
        $this->check('a tag stops being monitored (DELETE)', ! collect($this->api('GET', '/monitoring'))->pluck('tag')->contains('customer:7'));

        Artisan::call('horizon:terminate');
        $stopped = $this->waitUntil(fn () => ! $horizon->isRunning(), 20, 0.3);
        $this->check('horizon:terminate stops it', $stopped && $horizon->getExitCode() === 0, ['exit' => $horizon->getExitCode()]);
        $this->check('and its master leaves the dashboard', $this->waitUntil(fn () => $this->api('GET', '/masters') === [], 10, 0.3));
    }
}
