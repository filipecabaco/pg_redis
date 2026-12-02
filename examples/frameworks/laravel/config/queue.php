<?php

return [
    'default' => 'redis',

    'connections' => [
        'redis' => [
            'driver' => 'redis',
            'connection' => 'default',
            'queue' => 'default',
            'retry_after' => 90,
            'block_for' => null,
            'after_commit' => false,
        ],

        // A short retry_after, for the worker killed mid-job, and a blocking
        // pop (BLPOP on the queue's notify list) instead of polling.
        'redis-short' => [
            'driver' => 'redis',
            'connection' => 'default',
            'queue' => 'fragile',
            'retry_after' => 4,
            'block_for' => 1,
            'after_commit' => false,
        ],
    ],

    'batching' => [
        'database' => 'sqlite',
        'table' => 'job_batches',
    ],

    'failed' => [
        'driver' => 'database-uuids',
        'database' => 'sqlite',
        'table' => 'failed_jobs',
    ],
];
