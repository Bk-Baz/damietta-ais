import asyncio
import json
import os
import time
import urllib.request
from aiohttp import web
import websockets

WS_URL = "wss://ais.openwaters.io/v1/stream"
DAMIETTA_BBOX = [31.44, 31.73, 31.54, 31.83]
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "").strip()

COOLDOWN_SECONDS = 6 * 3600
last_seen = {}
vessel_names = {}


def send_to_webhook(payload: dict):
    if not WEBHOOK_URL:
        print("[Info] WEBHOOK_URL not set yet.")
        return
    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            WEBHOOK_URL,
            data=data,
            headers={
                "Content-Type": "application/json",
                "User-Agent": "damietta-ais-monitor/1.0",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            resp.read()
    except Exception as e:
        print(f"[Webhook Error] {e}")


def handle_event(ev: dict):
    mmsi = ev.get("mmsi")
    if not mmsi:
        return

    name = (ev.get("ship_name") or ev.get("name") or ev.get("vessel_name") or "").strip()
    if name:
        vessel_names[mmsi] = name

    lat = ev.get("lat")
    lon = ev.get("lon")
    if lat is None or lon is None:
        return

    now = time.time()
    if now - last_seen.get(mmsi, 0) < COOLDOWN_SECONDS:
        return

    last_seen[mmsi] = now
    record = {
        "port": "Damietta",
        "mmsi": mmsi,
        "ship_name": vessel_names.get(mmsi, "غير مسجل بعد"),
        "lat": lat,
        "lon": lon,
        "timestamp": ev.get("timestamp") or time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(now)),
    }

    print(f"[{record['timestamp']}] {record['ship_name']} | MMSI: {record['mmsi']}")
    send_to_webhook(record)


async def monitor_damietta():
    sub_msg = {"type": "subscribe", "bbox": [DAMIETTA_BBOX], "snapshot": True}
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                await ws.send(json.dumps(sub_msg))
                print("Subscribed to Damietta bbox:", DAMIETTA_BBOX)
                async for frame in ws:
                    ev = json.loads(frame)
                    if ev.get("type") == "event":
                        handle_event(ev)
                    elif ev.get("type") in ("welcome", "ack", "error"):
                        print(f"[{ev.get('type').upper()}] {ev}")
        except Exception as e:
            print(f"[Connection Error] {e} — reconnecting in 5s...")
            await asyncio.sleep(5)


async def health_check(request):
    return web.Response(text="Damietta AIS Monitor is running")


async def main():
    port = int(os.getenv("PORT", "10000"))
    app = web.Application()
    app.router.add_get("/", health_check)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    print(f"Health server listening on port {port}")

    await monitor_damietta()


if __name__ == "__main__":
    asyncio.run(main())