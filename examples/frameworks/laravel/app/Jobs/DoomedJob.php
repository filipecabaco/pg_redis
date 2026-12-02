<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Support\Facades\Cache;
use RuntimeException;
use Throwable;

/** Fails until the cache says the bug is fixed, then succeeds when retried. */
class DoomedJob implements ShouldQueue
{
    use Queueable;

    public $tries = 2;

    public function handle(): void
    {
        Probe::record('attempt', 'doomed', ['attempt' => $this->attempts()]);

        if (! Cache::get('doomed:fixed')) {
            throw new RuntimeException('doomed for now');
        }

        Probe::record('ran', 'doomed');
    }

    public function failed(Throwable $e): void
    {
        Probe::record('failed', 'doomed', ['message' => $e->getMessage()]);
    }
}
