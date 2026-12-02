<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;

class RecordJob implements ShouldQueue
{
    use Queueable;

    public function __construct(public string $label) {}

    public function handle(): void
    {
        Probe::record('ran', $this->label, ['queue' => $this->job?->getQueue(), 'attempt' => $this->attempts()]);
    }
}
