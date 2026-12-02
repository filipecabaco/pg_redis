<?php

namespace App\Support;

use Illuminate\Support\Collection;
use Illuminate\Support\Facades\DB;

/**
 * What the jobs, listeners and requests did, written to SQLite so that the
 * scenario's bookkeeping adds no Redis commands to what Laravel sends.
 */
class Probe
{
    public static function record(string $kind, string $name, array $data = []): void
    {
        DB::table('events')->insert([
            'kind' => $kind,
            'name' => $name,
            'data' => json_encode($data),
            'pid' => getmypid(),
            'at' => microtime(true),
        ]);
    }

    /** @return Collection<int, object> */
    public static function rows(string $kind, ?string $name = null): Collection
    {
        return DB::table('events')
            ->where('kind', $kind)
            ->when($name !== null, fn ($q) => str_contains($name, '%') ? $q->where('name', 'like', $name) : $q->where('name', $name))
            ->orderBy('at')
            ->get()
            ->map(function ($row) {
                $row->data = json_decode($row->data, true);

                return $row;
            });
    }
}
