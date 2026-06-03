# -*- coding: UTF-8 -*-
import asyncio
import time

import httpx


async def send_msg(keyword):
    async with httpx.AsyncClient() as c:
        data = {
            "msg_type": "text",
            "content": {
                "text": f"测试-{time.time()}-{keyword}"
            }
        }
        req = await c.request('POST', url="http://127.0.0.1:8818/send_message", json=data)
        print(req)


if __name__ == '__main__':
    async def test():
        for _ in range(100):
            await asyncio.gather(
                *(send_msg(f"{i}") for i in range(100))
            )
    asyncio.run(test())
