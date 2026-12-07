
"""Gestion des indicateurs meteorologiques dans Redis."""

import redis

from common import config


UPDATE_WEATHER_SCRIPT = """

local previous = redis.call(
    'HGET', KEYS[1], 'observed_at'
)

if previous and previous > ARGV[1] then
    return 0
end

if previous and previous == ARGV[1] then

    local temperature = redis.call(
        'HGET', KEYS[1], 'temperature'
    )

    if temperature then

        redis.call(
            'ZADD',
            KEYS[2],
            temperature,
            ARGV[2]
        )

        return 0

    end

end

redis.call(
    'HSET',
    KEYS[1],
    'observed_at', ARGV[1],
    'station_id', ARGV[2],
    'temperature', ARGV[3],
    'humidity', ARGV[4],
    'wind_speed', ARGV[5],
    'precipitation', ARGV[6],
    'surface_pressure', ARGV[7],
    'interval_seconds', ARGV[8],
    'source', ARGV[9]
)

redis.call(
    'ZADD',
    KEYS[2],
    ARGV[3],
    ARGV[2]
)

return 1

"""


def get_redis_connection():

    return redis.Redis(
        host=config.REDIS_HOST,
        port=config.REDIS_PORT,
        db=config.REDIS_DB,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
    )


def update_latest_weather(client, measurement):

    station_id = measurement["station_id"]

    latest_key = (
        f"weather:latest:{station_id}"
    )

    ranking_key = (
        "weather:ranking:temperature"
    )

    result = client.eval(
        UPDATE_WEATHER_SCRIPT,
        2,
        latest_key,
        ranking_key,
        measurement["observed_at"],
        station_id,
        measurement["temperature"],
        measurement["humidity"],
        measurement["wind_speed"],
        measurement["precipitation"],
        measurement["surface_pressure"],
        measurement["interval_seconds"],
        measurement["source"],
    )

    return result == 1


def get_latest_weather(client, station_id):

    return client.hgetall(
        f"weather:latest:{station_id}"
    )


def get_temperature_ranking(client):

    return client.zrevrange(
        "weather:ranking:temperature",
        0,
        -1,
        withscores=True,
    )
