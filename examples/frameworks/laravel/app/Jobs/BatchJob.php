<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Bus\Batchable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;

class BatchJob implements ShouldQueue
{
    use Batchable, Queueable;

    public function __construct(public int $n) {}

    public function handle(): void
    {
        if ($this->batch()?->cancelled()) {
            return;
        }

        Probe::record('ran', 'batch:'.$this->n, ['batch' => $this->batchId]);
    }
}
