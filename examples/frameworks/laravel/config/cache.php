<?php

return [
    'default' => 'redis',

    'stores' => [
        'redis' => [
            'driver' => 'redis',
            'connection' => 'cache',
            'lock_connection' => 'default',
        ],
    ],

    'prefix' => 'e2e_cache_',
];
