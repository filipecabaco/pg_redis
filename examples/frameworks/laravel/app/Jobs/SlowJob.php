<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;

/** Hangs on its first attempt, long enough for its worker to be killed. */
class SlowJob implements ShouldQueue
{
    use Queueable;

    public $tries = 3;

    public function handle(): void
    {
        Probe::record('start', 'slow', ['attempt' => $this->attempts()]);

        if ($this->attempts() === 1) {
            sleep(60);
        }

        Probe::record('ran', 'slow', ['attempt' => $this->attempts()]);
    }
}
