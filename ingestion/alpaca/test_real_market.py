import asyncio
import json
import os
import websockets

# =========================
# 配置区：当前使用官方测试流
# =========================
MODE = "real"  # 测试结束后改成 "real"

if MODE == "test":
    URL = "wss://stream.data.alpaca.markets/v2/test"
    SYMBOLS = ["FAKEPACA"]
else:
    URL = "wss://stream.data.alpaca.markets/v2/iex"
    SYMBOLS = ["AAPL", "MSFT", "NVDA", "SPY"]


async def main():
    key = os.getenv("APCA_API_KEY_ID")
    secret = os.getenv("APCA_API_SECRET_KEY")

    if not key or not secret:
        raise RuntimeError(
            "未找到 API Key 或 Secret。请先在当前终端设置环境变量。"
        )

    print(f"运行模式：{MODE}")
    print(f"连接地址：{URL}")
    print(f"订阅股票：{SYMBOLS}")

    async with websockets.connect(
            URL,
            ping_interval=20,
            ping_timeout=20,
            open_timeout=15,
    ) as ws:

        # 1. 接收连接确认
        print("\n连接响应：", await ws.recv())

        # 2. 身份认证
        await ws.send(json.dumps({
            "action": "auth",
            "key": key,
            "secret": secret,
        }))

        authenticated = False

        while not authenticated:
            raw = await ws.recv()
            response = json.loads(raw)
            messages = response if isinstance(response, list) else [response]

            for msg in messages:
                print("认证响应：", msg)

                if msg.get("T") == "error":
                    raise RuntimeError(f"认证失败：{msg}")

                if (
                        msg.get("T") == "success"
                        and msg.get("msg") == "authenticated"
                ):
                    authenticated = True

        # 3. 订阅测试行情
        await ws.send(json.dumps({
            "action": "subscribe",
            "trades": SYMBOLS,
            "quotes": SYMBOLS,
            "bars": SYMBOLS,
        }))

        print("\n订阅请求已发送，等待服务器消息……")

        # 4. 接收并解析消息
        async for raw in ws:
            response = json.loads(raw)
            messages = response if isinstance(response, list) else [response]

            for msg in messages:
                event_type = msg.get("T")
                symbol = msg.get("S", "")

                if event_type == "subscription":
                    print("\n[订阅确认]", msg)

                elif event_type == "error":
                    print("\n[服务器错误]", msg)

                elif event_type == "t":
                    print(
                        f"[成交] {symbol} | "
                        f"价格={msg.get('p')} | "
                        f"数量={msg.get('s')} | "
                        f"时间={msg.get('t')}"
                    )

                elif event_type == "q":
                    print(
                        f"[报价] {symbol} | "
                        f"买价={msg.get('bp')} | "
                        f"卖价={msg.get('ap')} | "
                        f"时间={msg.get('t')}"
                    )

                elif event_type == "b":
                    print(
                        f"[分钟K线] {symbol} | "
                        f"开盘={msg.get('o')} | "
                        f"最高={msg.get('h')} | "
                        f"最低={msg.get('l')} | "
                        f"收盘={msg.get('c')} | "
                        f"成交量={msg.get('v')} | "
                        f"时间={msg.get('t')}"
                    )

                else:
                    print("[其他消息]", msg)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n用户停止了行情接收。")
    except Exception as exc:
        print(f"\n程序运行失败：{type(exc).__name__}: {exc}")