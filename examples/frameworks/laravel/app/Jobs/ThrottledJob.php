<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Queue\Middleware\RateLimitedWithRedis;

/** At most two a second (the `e2e-jobs` limiter); the rest are released. */
class ThrottledJob implements ShouldQueue
{
    use Queueable;

    public $tries = 30;

    public function __construct(public int $n) {}

    public function middleware(): array
    {
        return [new RateLimitedWithRedis('e2e-jobs')];
    }

    public function handle(): void
    {
        Probe::record('ran', 'throttled', ['n' => $this->n, 'attempt' => $this->attempts()]);
    }
}
