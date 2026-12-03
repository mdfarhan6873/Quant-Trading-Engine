import asyncio
from core.redis_client import redis_db

async def main():
    await redis_db.connect()
    val = await redis_db.redis.get("FULL_MARKET_STATE")
    print(val)
    await redis_db.close()

asyncio.run(main())
