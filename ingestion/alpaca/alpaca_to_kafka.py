
import asyncio
import json
import os
from datetime import datetime, timezone

import websockets
from kafka import KafkaProducer
from kafka.errors import KafkaError

# 先用模拟行情验证链路，成功后再改成 real
MODE = "real"

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "stock-quotes"

REAL_SYMBOLS = ["AAPL", "MSFT", "NVDA", "SPY"]
TEST_SYMBOLS = ["FAKEPACA"]


def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8"),
        retries=5,
        acks="all",
        request_timeout_ms=30000,
    )


async def main():
    api_key = os.getenv("APCA_API_KEY_ID")
    api_secret = os.getenv("APCA_API_SECRET_KEY")

    if not api_key or not api_secret:
        raise RuntimeError(
            "缺少 APCA_API_KEY_ID 或 APCA_API_SECRET_KEY 环境变量"
        )

    if MODE == "test":
        url = "wss://stream.data.alpaca.markets/v2/test"
        symbols = TEST_SYMBOLS
    elif MODE == "real":
        url = "wss://stream.data.alpaca.markets/v2/iex"
        symbols = REAL_SYMBOLS
    else:
        raise ValueError("MODE 只能为 test 或 real")

    producer = create_producer()

    try:
        print(f"模式: {MODE}")
        print(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
        print(f"Topic: {KAFKA_TOPIC}")

        async with websockets.connect(
                url,
                ping_interval=20,
                ping_timeout=20,
                open_timeout=20,
                max_size=2**20,
        ) as ws:
            print("WebSocket connected")

            # 认证
            await ws.send(json.dumps({
                "action": "auth",
                "key": api_key,
                "secret": api_secret,
            }))

            authenticated = False

            while not authenticated:
                raw = await asyncio.wait_for(ws.recv(), timeout=20)
                messages = json.loads(raw)

                if isinstance(messages, dict):
                    messages = [messages]

                for msg in messages:
                    print("Alpaca:", msg)

                    if (
                            msg.get("T") == "success"
                            and msg.get("msg") == "authenticated"
                    ):
                        authenticated = True
                    elif msg.get("T") == "error":
                        raise RuntimeError(
                            f"Alpaca 认证失败: {msg}"
                        )

            print("Authentication successful")

            # 订阅成交、报价、分钟 K 线
            await ws.send(json.dumps({
                "action": "subscribe",
                "trades": symbols,
                "quotes": symbols,
                "bars": symbols,
            }))

            print("Subscription request sent")

            # 接收消息并写入 Kafka
            async for raw in ws:
                messages = json.loads(raw)

                if isinstance(messages, dict):
                    messages = [messages]

                for msg in messages:
                    event_type = msg.get("T")

                    if event_type in ("success", "subscription"):
                        print("Alpaca:", msg)
                        continue

                    if event_type == "error":
                        print("Alpaca error:", msg)
                        continue

                    if event_type not in ("t", "q", "b"):
                        continue

                    record = {
                        "source": "alpaca",
                        "mode": MODE,
                        "event_type": event_type,
                        "symbol": msg.get("S"),
                        "event_time": msg.get("t"),
                        "ingest_time": datetime.now(
                            timezone.utc
                        ).isoformat(),
                        "data": msg,
                    }

                    try:
                        metadata = producer.send(
                            KAFKA_TOPIC, value=record
                        ).get(timeout=10)

                        print(
                            f"Kafka OK | topic={metadata.topic} "
                            f"partition={metadata.partition} "
                            f"offset={metadata.offset} "
                            f"symbol={record['symbol']} "
                            f"type={event_type}"
                        )
                    except KafkaError as exc:
                        print("Kafka send failed:", exc)

    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("已停止")
