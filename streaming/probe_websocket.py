import asyncio
import json
from collections import Counter

from websockets.asyncio.client import connect


WS_URL = "wss://ws-feed.exchange.coinbase.com"


async def main():
    subscription = {
        "type": "subscribe",
        "product_ids": ["BTC-USD"],
        "channels": ["matches", "heartbeat"]
    }

    counts = Counter()
    samples = set()
    received_bytes = 0

    async with connect(WS_URL, open_timeout=10) as ws:
        await ws.send(json.dumps(subscription))

        print("Connected to Coinbase")

        try:
            async with asyncio.timeout(30):
                while True:
                    raw = await ws.recv()
                    message = json.loads(raw)

                    message_type = message["type"]
                    counts[message_type] += 1
                    received_bytes += len(raw.encode("utf-8"))

                    if message_type == "error":
                        raise RuntimeError(message)

                    if message_type not in samples:
                        print(message)
                        samples.add(message_type)

        except TimeoutError:
            pass

    print("\nMessage counts:", dict(counts))
    print("Received bytes:", received_bytes)


if __name__ == "__main__":
    asyncio.run(main())