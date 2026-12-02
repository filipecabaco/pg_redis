<?php

// SQLite holds what Laravel keeps in SQL (failed jobs, batches) and the
// scenario's own record of what ran, so every Redis command is Laravel's.
// Both Redis connections point at REDIS_DB.
$redis = fn () => [
    'host' => env('REDIS_HOST', '127.0.0.1'),
    'password' => env('REDIS_PASSWORD'),
    'port' => env('REDIS_PORT', '6379'),
    'database' => env('REDIS_DB', '0'),
];

return [
    'default' => 'sqlite',

    'connections' => [
        'sqlite' => [
            'driver' => 'sqlite',
            'database' => database_path('e2e.sqlite'),
            'prefix' => '',
            'foreign_key_constraints' => true,
            'busy_timeout' => 10000,
            'journal_mode' => 'wal',
            'synchronous' => 'normal',
        ],
    ],

    'redis' => [
        'client' => 'phpredis',

        'options' => [
            'cluster' => 'redis',
            'prefix' => 'e2e_database_',
        ],

        'default' => $redis(),
        'cache' => $redis(),
    ],
];
