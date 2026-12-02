<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Support\Facades\Cache;
use RuntimeException;

/** Fails under Horizon until fixed, then is retried from the dashboard API. */
class HzFailJob implements ShouldQueue
{
    use Queueable;

    public $tries = 1;

    public function tags(): array
    {
        return ['hz', 'failing'];
    }

    public function handle(): void
    {
        if (! Cache::get('hz:fixed')) {
            throw new RuntimeException('horizon job failed');
        }

        Probe::record('ran', 'hz-fail');
    }
}
