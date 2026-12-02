# Laravel's queues, Horizon, cache, sessions and broadcasting on pg_redis.
# Every package comes from Packagist at the version composer.lock pins; the
# phpredis extension from PECL. Only the app (app/, config/, routes/) is ours.
FROM php:8.4.28-cli-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends unzip procps \
 && rm -rf /var/lib/apt/lists/* \
 && docker-php-ext-install pcntl \
 && yes '' | pecl install redis-6.3.0 \
 && docker-php-ext-enable redis

COPY --from=composer:2.11.3 /usr/bin/composer /usr/bin/composer

WORKDIR /app
COPY composer.json composer.lock ./
RUN composer install --no-dev --no-scripts --no-autoloader --prefer-dist --no-interaction --no-progress

COPY . .
RUN mkdir -p storage/framework/cache storage/framework/sessions storage/framework/views storage/logs bootstrap/cache database \
 && composer dump-autoload --optimize --no-dev

ENV APP_NAME=pg_redis-e2e \
    APP_ENV=local \
    APP_DEBUG=true \
    LOG_CHANNEL=stderr \
    LOG_LEVEL=warning

CMD ["php", "artisan", "e2e"]
