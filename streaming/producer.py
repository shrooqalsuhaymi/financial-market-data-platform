import argparse
import asyncio
import json
import os
import random
import signal

from collections import Counter
from datetime import datetime, timezone

from confluent_kafka.aio import AIOProducer
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus


WS_URL = "wss://ws-feed.exchange.coinbase.com"
PRODUCT = "BTC-USD"
TOPIC = "coinbase.market.events"

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "127.0.0.1:9092"
)

EVENT_TYPES = {"match", "last_match", "heartbeat"}

MAX_PENDING = 100
RECEIVE_TIMEOUT = 10
MAX_BACKOFF = 30

SUBSCRIPTION = {
    "type": "subscribe",
    "product_ids": [PRODUCT],
    "channels": ["matches", "heartbeat"]
}


class FeedDisconnected(Exception):
    pass


class DeliveryState:

    def __init__(self):

        self.received_counts = Counter()
        self.delivered_counts = Counter()

        self.pending = {}
        self.peak_pending = 0
        self.backpressure_waits = 0
        self.connections = 0
        self.reconnects = 0

    def collect_completed(self):

        for future in list(self.pending):

            if future.done():

                event_type = self.pending.pop(future)

                future.result()

                self.delivered_counts[event_type] += 1

    async def wait_for_capacity(self):

        self.collect_completed()

        if len(self.pending) >= MAX_PENDING:

            self.backpressure_waits += 1

            await asyncio.wait(
                self.pending,
                return_when=asyncio.FIRST_COMPLETED
            )

            self.collect_completed()

    async def drain(self, producer):

        await producer.flush()

        if self.pending:
            await asyncio.gather(*self.pending)

        self.collect_completed()

    def report(self):

        print("Received messages:", dict(self.received_counts))
        print("Delivered messages:", dict(self.delivered_counts))
        print("Total received:", sum(self.received_counts.values()))
        print("Total delivered:", sum(self.delivered_counts.values()))
        print("Pending:", len(self.pending))
        print("Peak pending:", self.peak_pending)
        print("Backpressure waits:", self.backpressure_waits)
        print("Connections:", self.connections)
        print("Reconnects:", self.reconnects)


async def connect_to_coinbase():

    try:

        return await connect(
            WS_URL,
            open_timeout=10,
            close_timeout=5,
            ping_interval=20,
            ping_timeout=10
        )

    except InvalidStatus as error:

        if error.response.status_code in {
            429, 500, 502, 503, 504
        }:

            raise FeedDisconnected(
                f"Temporary HTTP error: "
                f"{error.response.status_code}"
            ) from error

        raise

    except (OSError, TimeoutError) as error:

        raise FeedDisconnected(str(error)) from error


async def stream_session(
    producer,
    state,
    deadline,
    stop_event,
    simulate_disconnect_after=None
):

    ws = await connect_to_coinbase()

    loop = asyncio.get_running_loop()

    connected_at = loop.time()
    last_report = connected_at

    state.connections += 1

    try:

        print("Connected to Coinbase")

        await ws.send(json.dumps(SUBSCRIPTION))

        while not stop_event.is_set():

            await state.wait_for_capacity()

            if stop_event.is_set():
                return

            remaining = (
                deadline - loop.time()
                if deadline is not None
                else RECEIVE_TIMEOUT
            )

            if remaining <= 0:
                return

            if (
                simulate_disconnect_after is not None
                and loop.time() - connected_at
                >= simulate_disconnect_after
            ):

                raise FeedDisconnected(
                    "SIMULATED CONNECTION LOSS"
                )

            try:

                raw = await asyncio.wait_for(
                    ws.recv(),
                    timeout=min(
                        RECEIVE_TIMEOUT,
                        remaining
                    )
                )

            except TimeoutError:

                if stop_event.is_set():
                    return

                if (
                    deadline is not None
                    and loop.time() >= deadline
                ):
                    return

                raise FeedDisconnected(
                    "WebSocket receive timeout"
                )

            received_at = datetime.now(timezone.utc)

            message = json.loads(raw)

            event_type = message.get("type")

            if event_type == "error":
                raise RuntimeError(message)

            if event_type == "subscriptions":
                print("Subscription confirmed")
                continue

            if event_type not in EVENT_TYPES:
                continue

            if message.get("product_id") != PRODUCT:
                raise ValueError("Unexpected product")

            state.received_counts[event_type] += 1

            event = {
                "schema_version": 1,
                "source": "coinbase",
                "product_id": PRODUCT,
                "event_type": event_type,
                "received_at": received_at.isoformat(),
                "payload": message
            }

            delivery = await producer.produce(
                topic=TOPIC,
                key=PRODUCT.encode("utf-8"),
                value=json.dumps(event).encode("utf-8")
            )

            state.pending[delivery] = event_type

            state.peak_pending = max(
                state.peak_pending,
                len(state.pending)
            )

            if loop.time() - last_report >= 60:

                state.report()

                last_report = loop.time()

    except ConnectionClosed as error:

        raise FeedDisconnected(str(error)) from error

    finally:

        await ws.close()


async def main(
    duration=30,
    simulate_disconnect_after=None,
    stop_event=None
):

    if stop_event is None:
        stop_event = asyncio.Event()

    if duration is not None and duration <= 0:
        raise ValueError("Invalid duration")

    producer = AIOProducer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": "coinbase-stream-producer",
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "request.timeout.ms": 10000,
            "delivery.timeout.ms": 30000
        },
        batch_size=50,
        buffer_timeout=0.1
    )

    state = DeliveryState()

    loop = asyncio.get_running_loop()

    deadline = (
        loop.time() + duration
        if duration is not None
        else None
    )

    failures = 0

    try:

        while not stop_event.is_set() and (
            deadline is None or loop.time() < deadline
        ):

            session_started = loop.time()

            try:

                await stream_session(
                    producer,
                    state,
                    deadline,
                    stop_event,
                    simulate_disconnect_after
                    if state.connections == 0
                    else None
                )

                break

            except FeedDisconnected as error:

                print("Disconnected:", error)

                await state.drain(producer)

                if stop_event.is_set():
                    break

                if loop.time() - session_started >= 60:
                    failures = 0

                if (
                    deadline is not None
                    and loop.time() >= deadline
                ):
                    break

                delay = min(
                    MAX_BACKOFF,
                    (2 ** min(failures, 5))
                    * random.uniform(0.8, 1.2)
                )

                failures += 1
                state.reconnects += 1

                if deadline is not None:

                    delay = min(
                        delay,
                        max(0, deadline - loop.time())
                    )

                print(
                    f"Reconnecting in {delay:.2f} seconds"
                )

                try:

                    await asyncio.wait_for(
                        stop_event.wait(),
                        timeout=delay
                    )

                except TimeoutError:
                    pass

        await state.drain(producer)

    finally:

        await producer.close()

        if state.pending:

            await asyncio.gather(
                *state.pending,
                return_exceptions=True
            )

    state.report()

    if not state.received_counts and not stop_event.is_set():
        raise RuntimeError("No market events received")

    if state.received_counts != state.delivered_counts:
        raise RuntimeError("Delivery count mismatch")

    print("Delivery reconciliation: PASS")
    print("Producer stopped")


async def run_service(duration):

    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()

    def request_shutdown(signum, frame):

        loop.call_soon_threadsafe(
            stop_event.set
        )

    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)

    await main(
        duration=duration,
        stop_event=stop_event
    )


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    mode = parser.add_mutually_exclusive_group()

    mode.add_argument(
        "--duration",
        type=int,
        default=30
    )

    mode.add_argument(
        "--continuous",
        action="store_true"
    )

    args = parser.parse_args()

    asyncio.run(
        run_service(
            None if args.continuous else args.duration
        )
    )