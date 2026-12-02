<?php

return [
    'use' => 'default',
    'prefix' => 'e2e_horizon:',
    'middleware' => ['web'],

    'waits' => ['redis:default' => 60, 'redis:hz-emails' => 60],

    'silenced' => [
        App\Jobs\HzSilentJob::class,
    ],

    'defaults' => [],

    // Horizon reads the block for APP_ENV, which is local.
    'environments' => [
        'local' => [
            // Horizon's own jobs (tag monitoring, retries from the dashboard)
            // land on `default`. Auto balancing gives each queue its own
            // pool and grows it with the queue's size.
            'supervisor-fast' => [
                'connection' => 'redis',
                'queue' => ['default', 'hz-emails'],
                'balance' => 'auto',
                'autoScalingStrategy' => 'size',
                'minProcesses' => 1,
                'maxProcesses' => 5,
                'balanceMaxShift' => 2,
                'balanceCooldown' => 1,
                'tries' => 1,
                'timeout' => 30,
                'sleep' => 0.2,
            ],
            'supervisor-notify' => [
                'connection' => 'redis',
                'queue' => ['hz-notify'],
                'balance' => 'simple',
                'maxProcesses' => 2,
                'tries' => 1,
                'timeout' => 30,
                'sleep' => 0.2,
            ],
        ],
    ],
];
