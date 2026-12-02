<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;

/** A job for Horizon's workers, with the tags the dashboard shows. */
class HzJob implements ShouldQueue
{
    use Queueable;

    public function __construct(public string $label, public int $sleepMs = 0, public array $extraTags = []) {}

    public function tags(): array
    {
        return ['hz', ...$this->extraTags];
    }

    public function handle(): void
    {
        if ($this->sleepMs > 0) {
            usleep($this->sleepMs * 1000);
        }

        Probe::record('ran', $this->label, ['queue' => $this->job?->getQueue()]);
    }
}
