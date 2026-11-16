import asyncio

from app.redis_client import (
    create_redis_pool,
    persist_consumer_group_name,
    results_key,
)

CRAWL_ALIAS = "crawl-341a7b4f302b"


async def main():
    redis = create_redis_pool()
    stream = results_key(CRAWL_ALIAS)
    group = persist_consumer_group_name(CRAWL_ALIAS)

    try:
        print("result_stream_length:", await redis.xlen(stream))
        print("consumer_groups:", await redis.xinfo_groups(stream))
        print("pending_results:", await redis.xpending(stream, group))
    finally:
        await redis.aclose()

asyncio.run(main())
