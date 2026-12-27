import asyncio
import json
from collections import Counter
from datetime import datetime, timedelta
from decimal import Decimal

from websockets.asyncio.client import connect
from extract import extract_trade_range
from url import API_URL


WS_URL = "wss://ws-feed.exchange.coinbase.com"


async def collect_trades():
    items = {}

    async with connect(WS_URL, open_timeout=10) as ws:
        await ws.send(json.dumps({
            "type": "subscribe",
            "product_ids": ["BTC-USD"],
            "channels": ["matches"]
        }))

        async with asyncio.timeout(60):
            while len(items) < 50:
                message = json.loads(await ws.recv())

                if message["type"] == "error":
                    raise RuntimeError(message)

                if message["type"] == "match":
                    items[message["trade_id"]] = message

    return items


def main():
    ws_trades = asyncio.run(collect_trades())

    rest_items, pages = extract_trade_range(
        API_URL,
        min(ws_trades),
        max(ws_trades)
    )

    rest_trades = {
        item["trade_id"]: item
        for item in rest_items
    }

    differences = Counter()
    time_differences = Counter()

    for trade_id, ws_trade in ws_trades.items():
        rest_trade = rest_trades[trade_id]

        for field in ["price", "size"]:
            if Decimal(ws_trade[field]) != Decimal(rest_trade[field]):
                differences[field] += 1

        if ws_trade["side"] != rest_trade["side"]:
            differences["side"] += 1

        ws_time = datetime.fromisoformat(ws_trade["time"])
        rest_time = datetime.fromisoformat(rest_trade["time"])

        delta = (ws_time - rest_time) // timedelta(microseconds=1)

        time_differences[delta] += 1

    print("Compared trades:", len(ws_trades))
    print("Price differences:", differences["price"])
    print("Size differences:", differences["size"])
    print("Side differences:", differences["side"])
    print("Time differences in microseconds:", dict(time_differences))
    print("Trades not received by WebSocket:",
          len(set(rest_trades) - set(ws_trades)))


if __name__ == "__main__":
    main()