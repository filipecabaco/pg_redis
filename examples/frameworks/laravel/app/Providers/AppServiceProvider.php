<?php

namespace App\Providers;

use Illuminate\Cache\RateLimiting\Limit;
use Illuminate\Support\Facades\RateLimiter;
use Illuminate\Support\ServiceProvider;

class AppServiceProvider extends ServiceProvider
{
    public function boot(): void
    {
        // The limiter the RateLimitedWithRedis job middleware reads.
        RateLimiter::for('e2e-jobs', fn () => Limit::perSecond(2));
    }
}
