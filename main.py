import asyncio
import json
import os
import time
import urllib.request
from aiohttp import web
import websockets

WS_URL = "wss://ais.openwaters.io/v1/stream"
# [lon_min, lat_min, lon_max, lat_max]
DAMIETTA_BBOX = [31.70, 31.42, 31.90, 31.65]
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "").strip()

COOLDOWN_SECONDS = 6 * 3600
last_seen = {}
vessel_names = {}
raw_event_logged = False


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
        print(f"[Webhook Sent] {payload['ship_name']} ({payload['mmsi']})")
    except Exception as e:
        print(f"[Webhook Error] {e}")


def extract_event_data(ev: dict) -> dict:
    for key in ("data", "payload", "event", "message"):
        nested = ev.get(key)
        if isinstance(nested, dict):
            merged = {**ev, **nested}
            return merged
    return ev


def handle_event(ev: dict):
    global raw_event_logged
    if not raw_event_logged:
        print(f"[RAW EVENT] {ev}")
        raw_event_logged = True

    data = extract_event_data(ev)

    mmsi = data.get("mmsi")
    if not mmsi:
        return

    name = (
        data.get("ship_name")
        or data.get("name")
        or data.get("vessel_name")
        or ""
    )
    name = str(name).strip()
    if name:
        vessel_names[mmsi] = name

    lat = data.get("lat")
    lon = data.get("lon")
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
        "timestamp": data.get("timestamp")
        or time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(now)),
    }

    print(f"[{record['timestamp']}] {record['ship_name']} | MMSI: {record['mmsi']}")
    send_to_webhook(record)


async def monitor_damietta():
    sub_msg = {"type": "subscribe", "bbox": [DAMIETTA_BBOX], "snapshot": True}
    while True:
        try:
            async with websockets.connect(
                WS_URL, ping_interval=20, ping_timeout=20
            ) as ws:
                await ws.send(json.dumps(sub_msg))
                print("Subscribed to Damietta bbox:", DAMIETTA_BBOX)
                async for frame in ws:
                    ev = json.loads(frame)
                    ev_type = ev.get("type")
                    if ev_type == "event":
                        handle_event(ev)
                    elif ev_type in ("welcome", "ack", "error"):
                        print(f"[{ev_type.upper()}] {ev}")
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
