<?php

namespace App\Events;

use Illuminate\Broadcasting\Channel;
use Illuminate\Broadcasting\PrivateChannel;
use Illuminate\Contracts\Broadcasting\ShouldBroadcast;

/** Broadcast from a queue worker, as a BroadcastEvent job. */
class OrderQueued implements ShouldBroadcast
{
    public function __construct(public int $orderId, public string $via = 'queue') {}

    public function broadcastOn(): array
    {
        return [new Channel('orders'), new PrivateChannel('orders.'.$this->orderId)];
    }

    public function broadcastAs(): string
    {
        return 'order.shipped';
    }
}
