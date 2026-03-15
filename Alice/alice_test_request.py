"""
Тестовый скрипт: один запрос к Алисе, сохранение сырых данных для поиска точной метки.
Запуск: python alice_test_request.py
Результат: alice_test_dump_*.txt и alice_test_dump_*.html
"""

import json
import os
import random
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

try:
    from playwright.sync_api import sync_playwright
    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    PLAYWRIGHT_AVAILABLE = False

try:
    from playwright_stealth import Stealth
    STEALTH_AVAILABLE = True
except ImportError:
    STEALTH_AVAILABLE = False

# Конфиг (как в основном скрипте)
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:124.0) Gecko/20100101 Firefox/124.0",
]
PROXY = os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
ALICE_HEADED = os.environ.get("ALICE_HEADED", "").strip().lower() in ("1", "true", "yes")
ALICE_FIREFOX = os.environ.get("ALICE_FIREFOX", "").strip().lower() in ("1", "true", "yes")
ALICE_USER_DATA = os.environ.get("ALICE_USER_DATA", "").strip()
ALICE_WAIT_SEC = int(os.environ.get("ALICE_WAIT_SEC", "25"))

TEST_QUERY = "чем электрическая зубная щетка лучше обычной"


def main():
    script_dir = Path(__file__).parent
    os.chdir(script_dir)

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_txt = script_dir / f"alice_test_dump_{ts}.txt"
    out_html = script_dir / f"alice_test_dump_{ts}.html"

    print(f"Запрос: {TEST_QUERY}")
    print(f"Ожидание: {ALICE_WAIT_SEC} сек")
    print(f"Результат: {out_txt.name}, {out_html.name}")
    print()

    if not PLAYWRIGHT_AVAILABLE:
        print("Playwright не установлен")
        return

    captured_responses: list = []

    def on_response(response):
        try:
            rurl = response.url
            if response.status == 200 and ("alice" in rurl.lower() or "dialogs" in rurl.lower() or "search" in rurl.lower() or "rpc" in rurl.lower()):
                try:
                    body = response.json()
                    captured_responses.append({
                        "url": rurl,
                        "body_preview": json.dumps(body, ensure_ascii=False)[:3000],
                        "body_keys": list(body.keys()) if isinstance(body, dict) else "list",
                    })
                except Exception:
                    pass
        except Exception:
            pass

    pw_ctx = sync_playwright()
    if STEALTH_AVAILABLE:
        pw_ctx = Stealth(
            navigator_languages_override=("ru-RU", "ru"),
            navigator_platform_override="Win32",
        ).use_sync(pw_ctx)
    pw = pw_ctx.__enter__()

    ua = random.choice(USER_AGENTS)
    user_data_dir = str(Path(ALICE_USER_DATA).resolve()) if ALICE_USER_DATA else None
    if user_data_dir:
        Path(user_data_dir).mkdir(parents=True, exist_ok=True)

    if user_data_dir and ALICE_FIREFOX:
        ctx = pw.firefox.launch_persistent_context(
            user_data_dir,
            headless=not ALICE_HEADED,
            user_agent=ua,
            locale="ru-RU",
            viewport={"width": 1920, "height": 1080},
        )
    elif user_data_dir:
        try:
            ctx = pw.chromium.launch_persistent_context(
                user_data_dir,
                headless=not ALICE_HEADED,
                user_agent=ua,
                locale="ru-RU",
                viewport={"width": 1920, "height": 1080},
                channel="msedge" if os.name == "nt" else None,
            )
        except Exception:
            ctx = pw.chromium.launch_persistent_context(
                user_data_dir,
                headless=not ALICE_HEADED,
                user_agent=ua,
                locale="ru-RU",
                viewport={"width": 1920, "height": 1080},
            )
    else:
        browser = pw.firefox.launch(headless=not ALICE_HEADED) if ALICE_FIREFOX else pw.chromium.launch(headless=not ALICE_HEADED)
        ctx = browser.new_context(user_agent=ua, locale="ru-RU", viewport={"width": 1920, "height": 1080})

    page = ctx.new_page()
    page.on("response", on_response)

    # Warmup
    page.goto("https://yandex.ru", wait_until="domcontentloaded", timeout=30000)
    time.sleep(2)

    # Поиск
    url = f"https://yandex.ru/search/?text={quote(TEST_QUERY)}&lr=84"
    page.goto(url, wait_until="domcontentloaded", timeout=60000)
    time.sleep(3)

    # Клик по вкладке Алиса
    for sel in ['a:has-text("Алиса")', 'button:has-text("Алиса")', '[role="tab"]:has-text("Алиса")', 'text=Поиск с Алисой']:
        try:
            el = page.locator(sel).first
            if el.count() > 0:
                el.click(timeout=5000)
                print("Клик по вкладке Алиса выполнен")
                break
        except Exception:
            pass

    print(f"Ожидание ответа ({ALICE_WAIT_SEC} сек)...")
    time.sleep(ALICE_WAIT_SEC)

    # Сбор данных
    page_text = page.inner_text("body")
    page_html = page.content()

    # Сохранение
    with open(out_txt, "w", encoding="utf-8") as f:
        f.write("=" * 80 + "\n")
        f.write("ПОЛНЫЙ ТЕКСТ СТРАНИЦЫ (body.inner_text)\n")
        f.write("=" * 80 + "\n\n")
        f.write(page_text)
        f.write("\n\n")
        f.write("=" * 80 + "\n")
        f.write("ПЕРЕХВАЧЕННЫЕ API ОТВЕТЫ\n")
        f.write("=" * 80 + "\n\n")
        for i, r in enumerate(captured_responses, 1):
            f.write(f"--- Ответ #{i} ---\n")
            f.write(f"URL: {r['url']}\n")
            f.write(f"Keys: {r['body_keys']}\n")
            f.write(f"Body preview:\n{r['body_preview']}\n\n")

    with open(out_html, "w", encoding="utf-8") as f:
        f.write(page_html)

    ctx.close()
    pw_ctx.__exit__(None, None, None)

    print(f"\nГотово! Проверьте файлы:")
    print(f"  {out_txt}")
    print(f"  {out_html}")
    print("\nНайдите в alice_test_dump_*.txt точную метку/селектор для ответа Алисы.")


if __name__ == "__main__":
    main()
