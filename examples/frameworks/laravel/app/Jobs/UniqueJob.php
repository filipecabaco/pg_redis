<?php

namespace App\Jobs;

use App\Support\Probe;
use Illuminate\Contracts\Queue\ShouldBeUnique;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;

class UniqueJob implements ShouldBeUnique, ShouldQueue
{
    use Queueable;

    public $uniqueFor = 60;

    public function __construct(public string $id) {}

    public function uniqueId(): string
    {
        return $this->id;
    }

    public function handle(): void
    {
        Probe::record('ran', 'unique:'.$this->id);
    }
}
