<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Support\Facades\Redis;

/** One at a time across every worker, through Redis::funnel. */
class FunnelJob implements ShouldQueue
{
    use Queueable;

    public $tries = 20;

    public function __construct(public int $n) {}

    public function handle(): void
    {
        Redis::funnel('e2e-funnel')->limit(1)->releaseAfter(30)->block(0)->then(function () {
            Probe::record('start', 'funnel', ['n' => $this->n]);
            usleep(600_000);
            Probe::record('end', 'funnel', ['n' => $this->n]);
        }, function () {
            Probe::record('blocked', 'funnel', ['n' => $this->n]);
            $this->release(1);
        });
    }
}
