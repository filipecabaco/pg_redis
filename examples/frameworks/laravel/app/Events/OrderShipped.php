<?php

namespace App\Events;

use Illuminate\Broadcasting\Channel;
use Illuminate\Broadcasting\PrivateChannel;
use Illuminate\Contracts\Broadcasting\ShouldBroadcastNow;

/** Broadcast at once, from the process that fires it. */
class OrderShipped implements ShouldBroadcastNow
{
    public function __construct(public int $orderId, public string $via = 'now') {}

    public function broadcastOn(): array
    {
        return [new Channel('orders'), new PrivateChannel('orders.'.$this->orderId)];
    }

    public function broadcastAs(): string
    {
        return 'order.shipped';
    }
}
