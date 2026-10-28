
import asyncio
import json
import os
from datetime import datetime, timezone

import websockets
from websockets.exceptions import ConnectionClosed
from kafka import KafkaProducer
from kafka.errors import KafkaError

# 先用模拟行情验证链路，成功后再改成 real
MODE = "real"

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "stock-quotes"

# 标的池：指数用 ETF 代理，Alpaca 的 IEX 流不提供指数本身
# SPY=标普500，QQQ=纳指100，ONEQ=纳指综合，DIA=道琼斯，IWM=罗素2000
INDEX_ETFS = ["SPY", "QQQ", "ONEQ", "DIA", "IWM"]
# 龙头个股
LEADER_STOCKS = ["AAPL", "MSFT", "NVDA", "GOOGL", "AMZN", "META", "TSLA"]
REAL_SYMBOLS = INDEX_ETFS + LEADER_STOCKS
TEST_SYMBOLS = ["FAKEPACA"]


class SymbolKeySerializer:
    """symbol -> bytes，同时实现新旧 kafka-python 序列化器接口"""

    def __call__(self, key):
        return key.encode("utf-8") if key else None

    def serialize(self, topic, data):
        return self(data)


class JSONValueSerializer:
    """dict -> UTF-8 JSON bytes，同时实现新旧接口"""

    def __call__(self, value):
        return json.dumps(value, ensure_ascii=False).encode("utf-8")

    def serialize(self, topic, data):
        return self(data)


def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        # 以 symbol 作为消息 key，保证同一标的进入同一分区、事件有序
        key_serializer=SymbolKeySerializer(),
        value_serializer=JSONValueSerializer(),
        retries=5,
        acks="all",
        request_timeout_ms=30000,
    )


async def stream_session(url, symbols, api_key, api_secret, producer):
    """建立一次 WebSocket 会话：认证、订阅并持续写入 Kafka。"""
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

        # 订阅成交与分钟 K 线
        # 不订阅 quotes：报价事件量远大于成交，多标的时单机会被压满
        await ws.send(json.dumps({
            "action": "subscribe",
            "trades": symbols,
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
                        KAFKA_TOPIC,
                        key=record["symbol"],
                        value=record,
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
    backoff = 5

    try:
        print(f"模式: {MODE}")
        print(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
        print(f"Topic: {KAFKA_TOPIC}")

        # 断线自动重连：指数退避 5s -> 60s，避免异常退出造成数据中断
        while True:
            try:
                await stream_session(
                    url, symbols, api_key, api_secret, producer
                )
                # 客户端正常结束（极少见）：短暂等待后重连
                backoff = 5
                print("连接已结束，5 秒后重连...")
                await asyncio.sleep(5)
            except (ConnectionClosed, OSError, asyncio.TimeoutError) as exc:
                print(f"连接中断: {type(exc).__name__}: {exc}")
                print(f"{backoff} 秒后重连...")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("已停止")
