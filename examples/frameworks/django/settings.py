# One settings module for the two ASGI servers, the Channels worker and
# main.py: every Redis user in it points at REDIS_URL, so all of them share
# the database the harness gives the run.
import os

URL = os.environ["REDIS_URL"]

SECRET_KEY = "pg_redis-frameworks-not-secret"
DEBUG = False
ALLOWED_HOSTS = ["*"]
ROOT_URLCONF = "app"
ASGI_APPLICATION = "app.application"
USE_TZ = True
DATABASES = {}

INSTALLED_APPS = ["django.contrib.sessions", "channels"]
MIDDLEWARE = ["django.contrib.sessions.middleware.SessionMiddleware"]

CACHES = {
    "default": {
        "BACKEND": "django.core.cache.backends.redis.RedisCache",
        "LOCATION": URL,
        "KEY_PREFIX": "fw",
        "TIMEOUT": 300,
    },
    # The same server under another prefix and version: its keys must not
    # collide with the default cache's.
    "other": {
        "BACKEND": "django.core.cache.backends.redis.RedisCache",
        "LOCATION": URL,
        "KEY_PREFIX": "other",
        "VERSION": 3,
    },
}

SESSION_ENGINE = "django.contrib.sessions.backends.cache"
SESSION_CACHE_ALIAS = "default"

# redis-py 8 gives every connection a 5 s socket timeout by default, and
# channels_redis blocks in BZPOPMIN for 5 s: the read times out as the reply
# arrives, against any Redis. The layers get a socket timeout past the block.
HOST = {"address": URL, "socket_timeout": 10}

CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "channels_redis.core.RedisChannelLayer",
        "CONFIG": {"hosts": [HOST], "capacity": 100, "expiry": 10, "group_expiry": 60},
    },
    # A small layer to see per-channel capacity and message expiry enforced.
    "small": {
        "BACKEND": "channels_redis.core.RedisChannelLayer",
        "CONFIG": {"hosts": [HOST], "prefix": "small", "capacity": 3, "expiry": 1},
    },
    "pubsub": {
        "BACKEND": "channels_redis.pubsub.RedisPubSubChannelLayer",
        "CONFIG": {"hosts": [HOST]},
    },
}

LOGGING = {"version": 1, "disable_existing_loggers": False, "root": {"level": "WARNING"}}
