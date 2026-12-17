import asyncio
import json
import os
import urllib.request
from playwright.async_api import async_playwright

# نطاق ميناء دمياط والمنطقة البحرية أمامه
MIN_LAT = 31.42
MAX_LAT = 31.65
MIN_LON = 31.70
MAX_LON = 31.90

WEBHOOK_URL = os.getenv("WEBHOOK_URL", "").strip()
TARGET_URL = (
    "https://www.marinetraffic.com/en/ais/home/"
    "centerx:31.80/centery:31.53/zoom:11"
)


def send_to_webhook(payload: dict):
    if not WEBHOOK_URL:
        print("[Info] WEBHOOK_URL not set.")
        return
    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            WEBHOOK_URL,
            data=data,
            headers={
                "Content-Type": "application/json",
                "User-Agent": "damietta-ais-probe/1.0",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            resp.read()
        print(f"[Webhook Sent] {len(payload.get('vessels', []))} vessels")
    except Exception as e:
        print(f"[Webhook Error] {e}")


def looks_like_vessel_payload(text: str) -> bool:
    keywords = ("SHIPNAME", "SHIP_ID", "MMSI", "LAT", "LON", "mmsi", "shipName")
    return any(k in text for k in keywords)


async def run_probe():
    captured_responses = 0

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=True,
            args=[
                "--no-sandbox",
                "--disable-blink-features=AutomationControlled",
            ],
        )
        context = await browser.new_context(
            viewport={"width": 1366, "height": 768},
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            ),
        )
        page = await context.new_page()

        async def on_response(response):
            nonlocal captured_responses
            url = response.url
            content_type = response.headers.get("content-type", "")
            if "json" in content_type or "marinetraffic" in url:
                try:
                    body = await response.text()
                    if len(body) < 2_000_000 and looks_like_vessel_payload(body):
                        captured_responses += 1
                        print(
                            f"[Candidate Response #{captured_responses}] "
                            f"{url} (len={len(body)})"
                        )
                except Exception:
                    pass

        page.on("response", on_response)

        print(f"Opening: {TARGET_URL}")
        await page.goto(TARGET_URL, wait_until="domcontentloaded", timeout=45000)
        await asyncio.sleep(12)

        title = await page.title()
        body_snippet = (await page.inner_text("body"))[:300].replace("\n", " ")
        print(f"[Page Title] {title}")
        print(f"[Body Snippet] {body_snippet}")
        print(f"[Summary] Captured {captured_responses} candidate responses.")

        await browser.close()


if __name__ == "__main__":
    asyncio.run(run_probe())
