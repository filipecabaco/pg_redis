<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;

/** Listed in horizon.silenced: kept out of Horizon's completed list. */
class HzSilentJob implements ShouldQueue
{
    use Queueable;

    public function handle(): void
    {
        Probe::record('ran', 'hz-silent');
    }
}
