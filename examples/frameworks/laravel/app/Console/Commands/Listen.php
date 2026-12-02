<?php

namespace App\Console\Commands;

use App\Support\Probe;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\Redis;

/**
 * What an Echo server does with the redis broadcaster: subscribe to the
 * channels (or a pattern) and read each event. Leaves after `count` events.
 */
class Listen extends Command
{
    protected $signature = 'e2e:listen {mode : subscribe or psubscribe} {channel} {count}';

    public function handle(): int
    {
        $mode = $this->argument('mode');
        $channel = $this->argument('channel');
        $left = (int) $this->argument('count');
        $connection = Redis::connection();

        $connection->{$mode}([$channel], function ($message, $from) use ($mode, $channel, $connection, &$left) {
            Probe::record('broadcast', $mode, ['channel' => $from, 'message' => json_decode($message, true)]);

            // phpredis ends the subscription loop once the client has
            // unsubscribed from everything; the callback reaches the client
            // through the same (cached) connection.
            if (--$left <= 0) {
                $connection->client()->{$mode === 'subscribe' ? 'unsubscribe' : 'punsubscribe'}([$channel]);
            }
        });

        return 0;
    }
}
