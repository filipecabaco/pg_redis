<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Queue\Middleware\WithoutOverlapping;

class OverlapJob implements ShouldQueue
{
    use Queueable;

    public $tries = 20;

    public function __construct(public string $label) {}

    public function middleware(): array
    {
        return [(new WithoutOverlapping('report'))->releaseAfter(1)->expireAfter(30)];
    }

    public function handle(): void
    {
        Probe::record('start', 'overlap', ['label' => $this->label, 'attempt' => $this->attempts()]);
        usleep(1_500_000);
        Probe::record('end', 'overlap', ['label' => $this->label]);
    }
}
