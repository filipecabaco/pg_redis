<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use RuntimeException;

/** Fails twice, then succeeds: released to the delayed set with a backoff. */
class FlakyJob implements ShouldQueue
{
    use Queueable;

    public $tries = 3;

    public $backoff = [1, 1];

    public function handle(): void
    {
        Probe::record('attempt', 'flaky', ['attempt' => $this->attempts()]);

        if ($this->attempts() < 3) {
            throw new RuntimeException('flaky attempt '.$this->attempts());
        }

        Probe::record('ran', 'flaky', ['attempt' => $this->attempts()]);
    }
}
