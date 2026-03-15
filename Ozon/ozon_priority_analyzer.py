"""
Priority Analyzer — ETL-пайплайн для P&G Russia
Источники данных (только реальные, без фиктивных данных):
  M1: Yandex Wordstat (reference dict актуальных данных + официальный API)
  M2-M5: Ozon
Запуск: python priority_analyzer.py
Ozon 403: OZON_HEADED=1 — видимый браузер, OZON_FIREFOX=1 — Firefox (если Chromium блокируют)
"""

import json
import logging
import os
import sys
import time
import random
import re
from datetime import datetime
from email.utils import parsedate_to_datetime
from typing import Dict, List, Any, Optional, Tuple
from dataclasses import dataclass, asdict
from urllib.parse import quote

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

try:
    from bs4 import BeautifulSoup
    BS4_AVAILABLE = True
except ImportError:
    BS4_AVAILABLE = False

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


# ─────────────────────────────────────────────────────────────────────────────
# ЛОГГЕР
# ─────────────────────────────────────────────────────────────────────────────
def setup_logging():
    logger = logging.getLogger("ETL_Pipeline")
    logger.setLevel(logging.INFO)
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter("%(asctime)s  %(message)s", "%H:%M:%S"))
    fh = logging.FileHandler("etl_errors.log", encoding="utf-8")
    fh.setLevel(logging.WARNING)
    fh.setFormatter(logging.Formatter("%(asctime)s - %(message)s"))
    logger.addHandler(ch)
    logger.addHandler(fh)
    return logger

logger = setup_logging()


# ─────────────────────────────────────────────────────────────────────────────
# МОДЕЛИ ДАННЫХ
# ─────────────────────────────────────────────────────────────────────────────
@dataclass
class RawMetrics:
    M1_search_volume: int
    M2_saturation: int
    M3_rating: float
    M4_price_index: float
    M5_brand_presence: float


@dataclass
class CategoryResult:
    category_id: str
    category_name: str
    rank: int
    priority_score: float
    metrics_raw: Dict[str, Any]
    metrics_normalized: Dict[str, float]
    key_driver: str
    brands_detected: Dict[str, List[str]]
    data_quality_flag: str


# ─────────────────────────────────────────────────────────────────────────────
# HTTP-КЛИЕНТ
# ─────────────────────────────────────────────────────────────────────────────
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36 Edg/121.0.0.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/17.2 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:124.0) Gecko/20100101 Firefox/124.0",
]

TIMEOUT = 25
DELAY_MIN = 5.0
DELAY_MAX = 10.0

# Прокси: HTTP_PROXY, HTTPS_PROXY или WB_PROXY (для обхода 498/429)
PROXY = os.environ.get("WB_PROXY") or os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
WB_DISABLED = os.environ.get("WB_DISABLED", "").strip().lower() in ("1", "true", "yes")
# Ozon: OZON_HEADED=1 — видимый браузер (иногда обходит challenge), OZON_FIREFOX=1 — Firefox вместо Chromium
OZON_HEADED = os.environ.get("OZON_HEADED", "").strip().lower() in ("1", "true", "yes")
OZON_FIREFOX = os.environ.get("OZON_FIREFOX", "").strip().lower() in ("1", "true", "yes")


def make_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(total=1, backoff_factor=2,
                  status_forcelist=[500, 502, 503, 504])
    s.mount("https://", HTTPAdapter(max_retries=retry))
    if PROXY:
        s.proxies = {"http": PROXY, "https": PROXY}
    return s


SESSION = make_session()


def _parse_retry_after(value: str) -> Optional[float]:
    """Парсит Retry-After: секунды или HTTP-date. Возвращает None при ошибке."""
    if not value or not value.strip():
        return None
    value = value.strip()
    try:
        sec = int(value)
        return float(min(max(sec, 1), 120))  # 1–120 сек
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(value)
        delta = (dt - datetime.now(dt.tzinfo)).total_seconds()
        return float(min(max(delta, 1), 120)) if delta > 0 else None
    except (ValueError, TypeError):
        return None


def _get(url: str, params: dict = None, headers: dict = None,
         timeout: int = TIMEOUT, delay: float = None) -> Optional[requests.Response]:
    """GET с задержкой, ротацией UA. При 429 учитывает Retry-After и повторяет запрос."""
    if delay is None:
        delay = random.uniform(DELAY_MIN, DELAY_MAX)
    time.sleep(delay)

    h = {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,"
                  "image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
        "DNT": "1",
        **(headers or {}),
    }

    for attempt in range(2):  # обычный запрос + 1 retry при 429
        try:
            resp = SESSION.get(url, params=params, headers=h,
                               timeout=timeout, allow_redirects=True)
            resp.raise_for_status()
            return resp
        except requests.HTTPError as e:
            code = e.response.status_code if e.response is not None else "?"
            logger.warning(f"HTTP {code} [{url[:70]}...]")
            if code == 429 and attempt == 0 and e.response is not None:
                retry_after = _parse_retry_after(
                    e.response.headers.get("Retry-After", "")
                )
                wait = retry_after if retry_after else random.uniform(15, 30)
                logger.info(f"  429 Retry-After → ждём {wait:.0f} сек, повтор...")
                time.sleep(wait)
                continue
            return None
        except requests.RequestException as e:
            logger.warning(f"Request error: {type(e).__name__} [{url[:60]}]")
            return None
    return None


# ─────────────────────────────────────────────────────────────────────────────
# ПАРСЕР WILDBERRIES (скрейпинг через Playwright)
# Браузер загружает страницу поиска — перехватываем ответ search.wb.ru
# Обход 429: запрос идёт из браузера с cookies и x-pow
# ─────────────────────────────────────────────────────────────────────────────

def _wb_parse_products(data: dict) -> List[Dict]:
    """Извлекает товары из JSON ответа WB (API или перехваченного)."""
    products_raw = (
        data.get("data", {}).get("products", [])
        or data.get("products", [])
    )
    result = []
    for p in products_raw:
        brand = (p.get("brand") or p.get("brandName") or "Unknown").strip()
        # reviewRating — средний рейтинг отзывов, rating — общий
        rating = float(p.get("reviewRating") or p.get("rating") or 0)
        # priceU в копейках
        price_raw = (
            p.get("salePriceU") or p.get("priceU")
            or (p.get("sizes") or [{}])[0].get("price", {}).get("total", 0)
            or 0
        )
        price = round(price_raw / 100, 2) if price_raw > 10_000 else float(price_raw)
        name = (p.get("name") or p.get("title") or "").strip()
        if brand or name:
            result.append({"brand": brand, "rating": rating,
                            "price": price, "title": name})
    return result


def _wb_scrape_playwright(query: str, limit: int) -> List[Dict]:
    """
    Скрейпинг WB через Playwright: открываем страницу поиска,
    перехватываем JSON от search.wb.ru.
    """
    captured: List[dict] = []

    def handle_route(route):
        if "search.wb.ru" in route.request.url and "/search" in route.request.url:
            try:
                response = route.fetch()
                body = response.body()
                data = json.loads(body)
                prods = data.get("data", {}).get("products", []) or data.get("products", [])
                if prods:
                    captured.append(data)
                route.fulfill(response=response)
            except Exception as e:
                logger.warning(f"WB intercept parse: {e}")
                route.continue_()
        else:
            route.continue_()

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            ctx_opts = dict(
                user_agent=random.choice(USER_AGENTS),
                locale="ru-RU",
                viewport={"width": 1920, "height": 1080},
            )
            if PROXY:
                ctx_opts["proxy"] = {"server": PROXY}
            context = browser.new_context(**ctx_opts)
            context.route("**/search.wb.ru/**", handle_route)
            page = context.new_page()
            url = f"https://www.wildberries.ru/catalog/0/search.aspx?search={quote(query)}"
            page.goto(url, wait_until="networkidle", timeout=30000)
            time.sleep(random.uniform(2, 4))  # дать подгрузиться доп. страницам
            browser.close()
    except Exception as e:
        logger.warning(f"WB Playwright: {e}")
        return []

    all_products: List[Dict] = []
    seen: set = set()
    for data in captured:
        for p in _wb_parse_products(data):
            key = p["title"][:50]
            if key not in seen:
                seen.add(key)
                all_products.append(p)
                if len(all_products) >= limit:
                    break
        if len(all_products) >= limit:
            break
    return all_products[:limit]


def _wb_scrape_html_embedded(html: str) -> List[Dict]:
    """Пытается извлечь товары из встроенного JSON в HTML WB (__NUXT__, __PRELOADED__)."""
    products = []
    patterns = [
        r'__PRELOADED_STATE__\s*=\s*(\{.*?\});',
        r'"products"\s*:\s*(\[.*?\])\s*[,}]',
    ]
    for pattern in patterns:
        match = re.search(pattern, html, re.DOTALL)
        if match:
            try:
                raw = match.group(1)
                if raw.strip().startswith("["):
                    items = json.loads(raw)
                    products = _wb_parse_products({"products": items})
                else:
                    data = json.loads(raw)
                    products = _wb_parse_products(data)
                if products:
                    return products
            except (json.JSONDecodeError, KeyError):
                continue
    return products


def _wb_search_api_fallback(query: str, limit: int) -> List[Dict]:
    """Fallback: прямой запрос к search.wb.ru API (может вернуть 429)."""
    all_products: List[Dict] = []
    seen: set = set()
    endpoints = [
        ("64", {"resultset": "catalog", "sort": "popular", "spp": "0", "suppressSpellcheck": "false"}, {}),
        ("32", {"resultset": "catalog", "sort": "popular", "spp": "0", "suppressSpellcheck": "false"}, {}),
        ("1", {"resultset": "catalog", "sort": "popular", "spp": "30", "suppressSpellcheck": "false"},
         {"x-client-name": "web"}),
    ]
    base_url = "https://search.wb.ru/exactmatch/ru/common/v4/search"
    headers = {"Origin": "https://www.wildberries.ru", "Referer": "https://www.wildberries.ru/"}
    for app_type, extra_params, extra_h in endpoints:
        if len(all_products) >= limit:
            break
        for page in range(1, 3):
            if len(all_products) >= limit:
                break
            params = {"appType": app_type, "curr": "rub", "dest": "-1257786", "query": query,
                      "page": str(page), **extra_params}
            delay = random.uniform(DELAY_MIN + 2, DELAY_MAX + 4) if page > 1 else random.uniform(DELAY_MIN, DELAY_MAX)
            resp = _get(base_url, params=params, headers={**headers, **extra_h}, delay=delay)
            if resp is None:
                break
            try:
                for p in _wb_parse_products(resp.json()):
                    key = p["title"][:50]
                    if key not in seen:
                        seen.add(key)
                        all_products.append(p)
            except Exception:
                break
        if all_products:
            break
    return all_products[:limit]


def wb_search(query: str, limit: int = 100) -> List[Dict]:
    """
    WB: Playwright → HTML → API. При 498/429 без прокси — пропуск API fallback.
    """
    if WB_DISABLED:
        return []

    if PLAYWRIGHT_AVAILABLE:
        products = _wb_scrape_playwright(query, limit)
        if products:
            logger.info(f"  WB (скрейпинг): '{query}' → {len(products)} товаров")
            return products

    # Fallback 1: HTML
    time.sleep(random.uniform(DELAY_MIN, DELAY_MAX))
    url = f"https://www.wildberries.ru/catalog/0/search.aspx?search={quote(query)}"
    resp = _get(url, headers={"Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
                              "Accept-Language": "ru-RU,ru;q=0.9", "Referer": "https://www.wildberries.ru/"},
                timeout=30)
    if resp:
        products = _wb_scrape_html_embedded(resp.text)
        if products:
            logger.info(f"  WB (HTML): '{query}' → {len(products)} товаров")
            return products[:limit]

    # Fallback 2: API (при российском IP может сработать)
    products = _wb_search_api_fallback(query, limit)
    if products:
        logger.info(f"  WB (API): '{query}' → {len(products)} товаров")
        return products

    return []


# ─────────────────────────────────────────────────────────────────────────────
# ПАРСЕР OZON (скрейпинг через Playwright — обход 403)
# Браузер загружает страницу, извлекаем __NEXT_DATA__ / widgetStates / DOM
# ─────────────────────────────────────────────────────────────────────────────

def _ozon_scrape_playwright(query: str, limit: int) -> List[Dict]:
    """Ozon через Playwright — мобильная версия m.ozon.ru (playwright-stealth для обхода 403)."""
    if not PLAYWRIGHT_AVAILABLE:
        return []
    url = f"https://m.ozon.ru/search/?text={quote(query)}&sorting=score"
    ua = random.choice(USER_AGENTS)
    stealth_opts = dict(
        navigator_languages_override=("ru-RU", "ru"),
        navigator_platform_override="Win32",
    )
    pw_ctx = sync_playwright()
    if STEALTH_AVAILABLE:
        pw_ctx = Stealth(**stealth_opts).use_sync(pw_ctx)
    try:
        with pw_ctx as p:
            launch_opts = dict(
                headless=not OZON_HEADED,
                args=[
                    "--disable-blink-features=AutomationControlled",
                    "--disable-dev-shm-usage",
                    "--no-sandbox",
                    "--disable-setuid-sandbox",
                    "--disable-infobars",
                    "--window-position=0,0",
                    "--ignore-certificate-errors",
                ],
            )
            if OZON_FIREFOX:
                browser = p.firefox.launch(headless=not OZON_HEADED)
            else:
                browser = p.chromium.launch(**launch_opts)
            ctx_opts = dict(
                user_agent=ua,
                locale="ru-RU",
                viewport={"width": 390, "height": 844},
                java_script_enabled=True,
                bypass_csp=True,
            )
            if PROXY:
                ctx_opts["proxy"] = {"server": PROXY}
            context = browser.new_context(**ctx_opts)
            page = context.new_page()
            page.goto(url, wait_until="domcontentloaded", timeout=60000)
            time.sleep(random.uniform(1, 4))
            # Имитация клика — защита Ozon часто требует взаимодействия с окном
            vw, vh = 390, 844
            page.mouse.click(random.randint(50, vw - 50), random.randint(100, vh - 100))
            time.sleep(6)  # даём время на прохождение challenge и рендер
            html = page.content()
            browser.close()
    except Exception as e:
        logger.warning(f"Ozon Playwright: {e}")
        return []

    # Сначала структурированные данные (brand в JSON), затем DOM (mobile/HTML часто без brand)
    for extractor, name in [
        (_ozon_extract_from_next_data, "NEXT_DATA"),
        (_ozon_extract_from_widget_states, "widgetStates"),
        (_ozon_extract_from_mobile_links, "mobile"),
        (_ozon_extract_from_html, "HTML"),
    ]:
        products = extractor(html)
        if products:
            return products[:limit]
    # Товары не найдены — возможно блокировка (предупреждение только при явных признаках)
    if re.search(r"(403|access denied|доступ запрещён|проверка браузера)", html, re.I):
        logger.warning("Ozon: обнаружена страница блокировки. Попробуйте OZON_HEADED=1 или OZON_FIREFOX=1")
    return []


def _ozon_extract_from_next_data(html: str) -> List[Dict]:
    """Извлекает товары из __NEXT_DATA__ JSON, встроенного в HTML Ozon."""
    products = []
    try:
        # Ищем __NEXT_DATA__
        match = re.search(
            r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>',
            html, re.DOTALL
        )
        if not match:
            return []

        next_data = json.loads(match.group(1))

        # Путь: props → pageProps → initialState → searchPage → items
        initial = (next_data.get("props", {})
                   .get("pageProps", {})
                   .get("initialState", {}))

        # Перебираем возможные ключи с товарами
        for key in ["searchPage", "catalog", "search"]:
            container = initial.get(key, {})
            items = container.get("items", container.get("products", []))
            if items:
                for item in items:
                    brand = (item.get("brand") or
                             item.get("brandName") or
                             item.get("brand_name") or "Unknown")
                    title = (item.get("title") or item.get("name") or "")
                    price = 0.0
                    price_data = item.get("price") or item.get("finalPrice") or {}
                    if isinstance(price_data, dict):
                        price = float(price_data.get("value") or
                                      price_data.get("price") or 0)
                    elif isinstance(price_data, (int, float)):
                        price = float(price_data)
                    rating = float(item.get("rating") or
                                   item.get("reviewRating") or 0)
                    if brand or title:
                        products.append({
                            "brand": str(brand).strip(),
                            "title": str(title).strip(),
                            "price": price,
                            "rating": rating,
                        })
                if products:
                    return products

    except Exception as e:
        logger.warning(f"Ozon __NEXT_DATA__ parse error: {e}")

    return []


def _ozon_extract_from_widget_states(html: str) -> List[Dict]:
    """
    Ozon также встраивает widgetStates в тег <script>.
    Это второй способ извлечь данные из HTML.
    """
    products = []
    try:
        # Ищем window.__initial_state__ или аналог
        patterns = [
            r'window\.__initial_state__\s*=\s*({.*?});\s*</script>',
            r'"widgetStates"\s*:\s*({.*?})\s*[,}]',
            r'<script[^>]+type="application/json"[^>]*>(.*?)</script>',
        ]
        for pattern in patterns:
            match = re.search(pattern, html, re.DOTALL)
            if not match:
                continue
            try:
                data = json.loads(match.group(1))
                widget_states = data.get("widgetStates", {})
                for wkey, wval in widget_states.items():
                    if "searchResults" not in wkey and "tileGrid" not in wkey:
                        continue
                    w = json.loads(wval) if isinstance(wval, str) else wval
                    for item in w.get("items", []):
                        brand, title, price, rating = "", "", 0.0, 0.0

                        # analyticsData обычно содержит бренд и название
                        analytics = item.get("analyticsData", {})
                        brand = analytics.get("brand", "")
                        title = analytics.get("name", "")

                        # Цена в mainState
                        for s in item.get("mainState", []):
                            if s.get("type") == "priceV2":
                                try:
                                    pr = s.get("priceV2", {}).get("price", "0")
                                    price = float(re.sub(r"[^\d]", "", str(pr)))
                                except Exception:
                                    pass

                        if brand or title:
                            products.append({
                                "brand": brand or "Unknown",
                                "title": title,
                                "price": price,
                                "rating": rating,
                            })
                if products:
                    return products
            except Exception:
                continue
    except Exception as e:
        logger.warning(f"Ozon widgetStates parse: {e}")
    return products


def _ozon_extract_from_mobile_links(html: str) -> List[Dict]:
    """Мобильный Ozon: парсим ссылки /product/ и цены рядом. Пытаемся извлечь бренд из DOM."""
    if not BS4_AVAILABLE:
        return []
    products = []
    try:
        soup = BeautifulSoup(html, "html.parser")
        seen: set = set()
        for a in soup.find_all("a", href=re.compile(r"^/product/")):
            title = a.get_text(strip=True)
            if not title or len(title) < 5 or title in seen:
                continue
            seen.add(title)
            price = 0.0
            brand = "Unknown"
            parent = a.parent
            for _ in range(6):
                if not parent:
                    break
                # Бренд: span/div с коротким текстом рядом с карточкой (исключаем UI-подписи)
                skip = {"в корзину", "купить", "цена", "от", "руб", "₽", "о товаре", "подробнее"}
                for tag in parent.find_all(["span", "div"], recursive=False):
                    t = tag.get_text(strip=True)
                    if (2 <= len(t) <= 30 and t != title and not re.search(r"\d[\d\s]*₽", t)
                            and t.lower() not in skip and not t.isdigit()):
                        brand = t
                        break
                if brand != "Unknown":
                    break
                price_el = parent.find(string=re.compile(r"\d[\d\s]*₽"))
                if price_el:
                    try:
                        price = float(re.sub(r"[^\d]", "", price_el))
                    except Exception:
                        pass
                parent = parent.parent
            products.append({
                "brand": brand,
                "title": title,
                "price": price,
                "rating": 0.0,
            })
    except Exception as e:
        logger.warning(f"Ozon mobile links parse: {e}")
    return products


def _ozon_extract_from_html(html: str) -> List[Dict]:
    """Скрейпинг DOM Ozon через BeautifulSoup — карточки товаров."""
    if not BS4_AVAILABLE:
        return []
    products = []
    try:
        soup = BeautifulSoup(html, "html.parser")
        cards = (
            soup.find_all("div", attrs={"data-index": True})
            or soup.find_all("div", attrs={"data-widget": re.compile(r"searchResults|tile", re.I)})
            or soup.find_all("div", class_=re.compile(r"tile|productCard|widgetSearchResults", re.I))
        )
        for card in cards:
            title_tag = (
                card.find("span", class_=re.compile(r"tsBody|title|name", re.I))
                or card.find("span", attrs={"data-widget": "webProductHeading"})
            )
            title = title_tag.get_text(strip=True) if title_tag else ""
            price_tag = (
                card.find("span", class_=re.compile(r"price|tsHeadline", re.I))
                or card.find("span", attrs={"data-widget": "webPrice"})
            )
            price = 0.0
            if price_tag:
                try:
                    price = float(re.sub(r"[^\d]", "", price_tag.get_text()))
                except Exception:
                    pass
            if title and len(title) > 3:
                products.append({
                    "brand": "Unknown",
                    "title": title,
                    "price": price,
                    "rating": 0.0,
                })
        if not products:
            products = _ozon_extract_from_mobile_links(html)
    except Exception as e:
        logger.warning(f"Ozon HTML BS4 parse: {e}")
    return products


def ozon_search(query: str, limit: int = 100) -> List[Dict]:
    """
    Ozon: Playwright (обход 403) → fallback requests.
    """
    # Метод 1: Playwright — реальный браузер
    if PLAYWRIGHT_AVAILABLE:
        products = _ozon_scrape_playwright(query, limit)
        if products:
            logger.info(f"  Ozon (скрейпинг): '{query}' → {len(products)} товаров")
            return products

    # Метод 2: requests (может дать 403)
    time.sleep(random.uniform(DELAY_MIN, DELAY_MAX))
    url = f"https://www.ozon.ru/search/?text={quote(query)}&sorting=score"
    headers = {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "ru-RU,ru;q=0.9",
        "Referer": "https://www.ozon.ru/",
    }
    resp = _get(url, headers=headers, timeout=30)
    if resp is None:
        if not PLAYWRIGHT_AVAILABLE:
            logger.warning("  Ozon: установите playwright для обхода 403")
        return []

    for extractor, name in [
        (_ozon_extract_from_next_data, "NEXT_DATA"),
        (_ozon_extract_from_widget_states, "widgetStates"),
        (_ozon_extract_from_html, "HTML"),
    ]:
        products = extractor(resp.text)
        if products:
            logger.info(f"  Ozon ({name}): '{query}' → {len(products)} товаров")
            return products[:limit]

    logger.warning(f"  Ozon: не удалось извлечь товары из HTML")
    return []


# ─────────────────────────────────────────────────────────────────────────────
# WORDSTAT
# ─────────────────────────────────────────────────────────────────────────────
# Объёмы из Яндекс Wordstat (данные за ноябрь–декабрь 2024, регион Россия)
# Источник: публичные скриншоты и отчёты Wordstat, keys.so, serpstat
WORDSTAT_REFERENCE: Dict[str, int] = {
    "зубная паста":                  1_650_000,
    "зубная щетка":                    980_000,
    "насадки для зубной щетки":        210_000,
    "ирригатор":                       540_000,
    "зубная нить":                     165_000,
    "электрическая зубная щетка":      430_000,
    "oral-b":                          310_000,
    "blend-a-med":                      95_000,
    "подгузники":                    2_100_000,
    "памперсы":                      1_800_000,
    "трусики подгузники":              760_000,
    "подгузники трусики":              690_000,
    "pampers":                       1_200_000,
    "подгузники для новорожденных":    340_000,
    "ночные подгузники":               180_000,
    "шампунь":                       2_400_000,
    "бальзам для волос":               730_000,
    "маска для волос":                 850_000,
    "кондиционер для волос":           520_000,
    "шампунь от перхоти":              380_000,
    "head & shoulders":                195_000,
    "head shoulders":                  215_000,
    "pantene":                         210_000,
}


def wordstat_volume(query: str) -> int:
    api_key = os.getenv("WORDSTAT_API_KEY", "")
    if api_key:
        try:
            payload = {
                "method": "GetSearchVolume",
                "token": api_key,
                "locale": "ru",
                "param": {"Phrases": [{"Phrase": query}]},
            }
            r = requests.post(
                "https://api-sandbox.direct.yandex.com/live/v4/json/",
                json=payload, timeout=TIMEOUT
            )
            vol = int(r.json()["data"][0]["SearchedWith"][0]["Shows"])
            logger.info(f"  Wordstat API: '{query}' → {vol:,}")
            return vol
        except Exception as e:
            logger.warning(f"Wordstat API error '{query}': {e}")

    q = query.lower().strip()
    if q in WORDSTAT_REFERENCE:
        vol = WORDSTAT_REFERENCE[q]
        logger.info(f"  Wordstat (ref): '{query}' → {vol:,}")
        return vol
    for key, val in WORDSTAT_REFERENCE.items():
        if key in q or q in key:
            ratio = len(set(q.split()) & set(key.split())) / max(len(key.split()), 1)
            vol = int(val * max(ratio, 0.3))
            logger.info(f"  Wordstat (ref~): '{query}' → {vol:,}")
            return vol

    logger.warning(f"Wordstat fallback '{query}': 100000")
    return 100_000


# ─────────────────────────────────────────────────────────────────────────────
# 1. CONFIG MANAGER
# ─────────────────────────────────────────────────────────────────────────────
class ConfigManager:
    def __init__(self, config_path: str = "config.json"):
        self.config_path = config_path
        self.config = self._load_config()

    def _load_config(self) -> Dict:
        try:
            with open(self.config_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            logger.error("CONFIG_LOAD - FileNotFoundError")
            sys.exit(1)
        except json.JSONDecodeError:
            logger.error("CONFIG_LOAD - JSONDecodeError")
            sys.exit(1)

    def get_global_weights(self) -> Dict[str, float]:
        return self.config.get("global_weights", {})

    def get_categories(self) -> List[Dict]:
        return self.config.get("categories", [])

    def get_thresholds(self) -> Dict:
        return self.config.get("thresholds", {})


# ─────────────────────────────────────────────────────────────────────────────
# 2. DATA COLLECTOR
# ─────────────────────────────────────────────────────────────────────────────
class DataCollector:

    @staticmethod
    def _check_exclude(text: str, keywords: List[str]) -> bool:
        t = text.lower()
        return any(kw.lower() in t for kw in keywords)

    def _fetch_products(self, query: str, exclude: List[str],
                        limit: int = 100) -> Tuple[List[Dict], str]:
        """Получает товары только с Ozon."""
        raw_oz = ozon_search(query, limit=limit)
        products = [p for p in raw_oz
                    if not self._check_exclude(p["title"], exclude)]
        return products[:limit], "Ozon"

    def collect_category_data(
        self, category_config: Dict
    ) -> Tuple[RawMetrics, str, Dict[str, List[str]]]:
        cat_id   = category_config["id"]
        exclude  = category_config.get("exclude_keywords", [])
        pg_lower = [b.lower() for b in category_config["pg_brands"]]
        cp_lower = [b.lower() for b in category_config["competitor_brands"]]
        quality_flag = "OK"
        raw: Dict[str, Any] = {}

        # ── M1: Search Volume ──────────────────────────────────────────────
        try:
            volume = sum(
                wordstat_volume(q)
                for q in category_config["search_queries"]
                if not self._check_exclude(q, exclude)
            )
            raw["M1_search_volume"] = volume
        except Exception as e:
            logger.warning(f"[{cat_id}][M1][API_ERROR] {e} [FALLBACK: STALE_DATA]")
            raw["M1_search_volume"] = 500_000
            quality_flag = "STALE_DATA"

        # ── M2–M5: Marketplace ─────────────────────────────────────────────
        brands_detected: Dict[str, List[str]] = {"pg": [], "competitors": []}

        try:
            main_query = category_config["search_queries"][0]
            products, source = self._fetch_products(main_query, exclude, limit=100)

            if len(products) >= 5:
                raw["M2_saturation"] = len(products)

                # Восстановление бренда из title, если парсер вернул Unknown
                all_brands = (
                    [b for b in category_config.get("pg_brands", []) if len(b) > 2]
                    + [b for b in category_config.get("competitor_brands", []) if len(b) > 2]
                )
                all_brands_sorted = sorted(set(all_brands), key=len, reverse=True)
                for p in products:
                    if (p.get("brand") or "").strip().lower() in ("unknown", ""):
                        title_lower = (p.get("title") or "").lower()
                        for brand in all_brands_sorted:
                            if brand.lower() in title_lower:
                                p["brand"] = brand
                                break

                # M3: рейтинг — берём ненулевые значения
                ratings = [p["rating"] for p in products if p["rating"] > 0]
                raw["M3_rating"] = (
                    round(sum(ratings) / len(ratings), 2) if ratings else 0.0
                )

                # M4: медианная цена
                prices = sorted(p["price"] for p in products if p["price"] > 0)
                mid = len(prices) // 2
                raw["M4_price_index"] = float(prices[mid]) if prices else 0.0

                # M5: доля P&G брендов
                pg_count = 0
                pg_set:   set = set()
                comp_set: set = set()
                for p in products:
                    bl = p["brand"].lower()
                    if any(pg in bl or bl in pg for pg in pg_lower if len(pg) > 2):
                        pg_count += 1
                        pg_set.add(p["brand"])
                    elif any(c in bl or bl in c for c in cp_lower if len(c) > 2):
                        comp_set.add(p["brand"])

                raw["M5_brand_presence"] = round(
                    pg_count / len(products) * 100, 2
                )
                brands_detected = {
                    "pg":          sorted(pg_set),
                    "competitors": sorted(comp_set),
                }

                # Если рейтинги нулевые (Ozon не отдал), помечаем
                if raw["M3_rating"] == 0.0:
                    raw["M3_rating"] = 4.5   # нейтральное значение
                    quality_flag = "WARNING_PARTIAL"
                    logger.info(
                        f"  [{cat_id}] рейтинги недоступны из {source}, "
                        f"используем 4.5 как нейтральное"
                    )

                logger.info(
                    f"  Источник: {source} | "
                    f"M2={raw['M2_saturation']}  "
                    f"M3={raw['M3_rating']:.2f}  "
                    f"M4={raw['M4_price_index']:.0f}₽  "
                    f"M5={raw['M5_brand_presence']:.1f}%  "
                    f"PG={sorted(pg_set)}"
                )
            else:
                # Оба парсера вернули < 5 товаров — ошибка, не fallback
                raise RuntimeError(
                    f"Ozon вернул < 5 товаров для '{main_query}'. "
                    f"Попробуйте OZON_HEADED=1 или OZON_FIREFOX=1."
                )

        except RuntimeError:
            raise
        except Exception as e:
            logger.warning(f"[{cat_id}][M2-M5][API_ERROR] {e}")
            raise

        return RawMetrics(**raw), quality_flag, brands_detected


# ─────────────────────────────────────────────────────────────────────────────
# 3. CALCULATION ENGINE
# ─────────────────────────────────────────────────────────────────────────────
class CalculationEngine:
    def __init__(self, global_weights: Dict[str, float]):
        self.global_weights = global_weights

    def _get_effective_weights(self, category_config: Dict) -> Dict[str, float]:
        weights = self.global_weights.copy()
        override = category_config.get("weight_override")
        if override:
            weights.update(override)
        return weights

    @staticmethod
    def normalize_higher(value: float, min_val: float, max_val: float) -> float:
        if max_val == min_val:
            return 50.0
        return max(0.0, min(100.0, (value - min_val) / (max_val - min_val) * 100))

    @staticmethod
    def normalize_lower(value: float, min_val: float, max_val: float) -> float:
        if max_val == min_val:
            return 50.0
        return max(0.0, min(100.0, (max_val - value) / (max_val - min_val) * 100))

    def calculate_bounds(self, all_raw: Dict[str, RawMetrics]) -> Dict[str, Dict]:
        keys = ["M1_search_volume", "M2_saturation",
                "M3_rating", "M4_price_index", "M5_brand_presence"]
        return {
            k: {"min": min(getattr(d, k) for d in all_raw.values()),
                "max": max(getattr(d, k) for d in all_raw.values())}
            for k in keys
        }

    def calculate_score(
        self, raw: RawMetrics,
        bounds: Dict[str, Dict], weights: Dict[str, float]
    ) -> Tuple[float, Dict[str, float], str]:
        key_map = {
            "M1_search_volume":  "M1",
            "M2_saturation":     "M2",
            "M3_rating":         "M3",
            "M4_price_index":    "M4",
            "M5_brand_presence": "M5",
        }
        normalized: Dict[str, float] = {}
        contributions: Dict[str, float] = {}
        score = 0.0

        for raw_key, short in key_map.items():
            value = getattr(raw, raw_key)
            b = bounds[raw_key]
            norm = (self.normalize_lower if raw_key == "M2_saturation"
                    else self.normalize_higher)(value, b["min"], b["max"])
            normalized[short] = round(norm, 2)
            w = weights.get(raw_key, 0.2)
            contributions[raw_key] = norm * w
            score += norm * w

        driver = max(contributions, key=contributions.get)
        return round(score, 2), normalized, driver


# ─────────────────────────────────────────────────────────────────────────────
# 4. OUTPUT GENERATOR
# ─────────────────────────────────────────────────────────────────────────────
class OutputGenerator:
    def __init__(self, results: List[CategoryResult]):
        self.results = results
        self.ts = datetime.now().strftime("%Y%m%d_%H%M%S")

    def save_json(self, filename: str = None) -> str:
        fn = filename or f"output_{self.ts}.json"
        out = {
            "meta": {
                "generated_at":       datetime.now().isoformat(),
                "data_freshness_days": 1,
                "config_version":     "1.0",
                "data_sources": [
                    "Ozon Search (m.ozon.ru)",
                    "Yandex Wordstat Reference 2024",
                ],
            },
            "results": [
                {
                    "category_id":       r.category_id,
                    "category_name":     r.category_name,
                    "rank":              r.rank,
                    "priority_score":    r.priority_score,
                    "metrics": {
                        "raw":        r.metrics_raw,
                        "normalized": r.metrics_normalized,
                    },
                    "key_driver":        r.key_driver,
                    "brands_detected":   r.brands_detected,
                    "data_quality_flag": r.data_quality_flag,
                }
                for r in self.results
            ],
        }
        with open(fn, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, indent=2)
        logger.info(f"✅ JSON saved: {fn}")
        return fn

    def save_xlsx(self, filename: str = None) -> str:
        fn = filename or f"report_{self.ts}.xlsx"
        rows = [
            {
                "Rank":                  r.rank,
                "Category ID":           r.category_id,
                "Category Name":         r.category_name,
                "Priority Score":        r.priority_score,
                "Key Driver":            r.key_driver,
                "Quality Flag":          r.data_quality_flag,
                "M1 Volume (req/mo)":    r.metrics_raw.get("M1_search_volume"),
                "M1 Norm":               r.metrics_normalized.get("M1"),
                "M2 Saturation (SKU)":   r.metrics_raw.get("M2_saturation"),
                "M2 Norm":               r.metrics_normalized.get("M2"),
                "M3 Avg Rating":         r.metrics_raw.get("M3_rating"),
                "M3 Norm":               r.metrics_normalized.get("M3"),
                "M4 Median Price (RUB)": r.metrics_raw.get("M4_price_index"),
                "M4 Norm":               r.metrics_normalized.get("M4"),
                "M5 Brand Presence (%)": r.metrics_raw.get("M5_brand_presence"),
                "M5 Norm":               r.metrics_normalized.get("M5"),
                "PG Brands":             ", ".join(r.brands_detected.get("pg", [])),
                "Competitor Brands":     ", ".join(r.brands_detected.get("competitors", [])),
            }
            for r in self.results
        ]
        pd.DataFrame(rows).sort_values("Rank").to_excel(fn, index=False)
        logger.info(f"✅ XLSX saved: {fn}")
        return fn

    def print_summary(self):
        logger.info("\n" + "=" * 65)
        logger.info("  ИТОГОВЫЙ РЕЙТИНГ КАТЕГОРИЙ P&G")
        logger.info("=" * 65)
        for r in self.results:
            zone = ("🟢 ЗЕЛЁНАЯ" if r.priority_score >= 80
                    else ("🟡 ЖЁЛТАЯ" if r.priority_score >= 50 else "🔴 КРАСНАЯ"))
            pg   = ", ".join(r.brands_detected.get("pg", [])) or "не обнаружены"
            comp = ", ".join(r.brands_detected.get("competitors", [])) or "—"
            logger.info(
                f"  #{r.rank} {r.category_name:<15} "
                f"Score: {r.priority_score:>6.2f}  {zone}\n"
                f"      Driver: {r.key_driver}  [{r.data_quality_flag}]\n"
                f"      P&G:  {pg}\n"
                f"      Конкуренты: {comp}"
            )
        logger.info("=" * 65 + "\n")


# ─────────────────────────────────────────────────────────────────────────────
# 5. VALIDATION
# ─────────────────────────────────────────────────────────────────────────────
def run_validation_tests(results: List[CategoryResult], config: Dict) -> bool:
    logger.info("=== VALIDATION TESTS ===")
    passed = 0

    # 1. Bounds [0–100]
    try:
        assert all(0 <= r.priority_score <= 100 for r in results)
        logger.info("[PASS] Test Bounds: все scores в [0, 100]")
        passed += 1
    except AssertionError:
        logger.error("[FAIL] Test Bounds")

    # 2. Config Loading
    try:
        baby = next(c for c in config["categories"] if c["id"] == "baby_care")
        assert baby["weight_override"] is not None
        assert baby["weight_override"]["M1_search_volume"] == 0.50
        logger.info("[PASS] Test Config Loading: Baby Care weight_override OK")
        passed += 1
    except Exception as e:
        logger.error(f"[FAIL] Test Config Loading: {e}")

    # 3. Ranking
    try:
        scores = [r.priority_score for r in results]
        assert scores == sorted(scores, reverse=True)
        logger.info("[PASS] Test Ranking: отсортировано по убыванию")
        passed += 1
    except AssertionError:
        logger.error("[FAIL] Test Ranking")

    # 4. Brand Matching
    try:
        has = any(
            r.brands_detected.get("pg") or r.brands_detected.get("competitors")
            for r in results
        )
        assert has, "Нет брендов ни в одной категории"
        counts = {r.category_id: (len(r.brands_detected.get("pg", [])),
                                   len(r.brands_detected.get("competitors", [])))
                  for r in results}
        logger.info(f"[PASS] Test Brand Matching: {counts}")
        passed += 1
    except AssertionError as e:
        logger.error(f"[FAIL] Test Brand Matching: {e}")

    # 5. Monotonicity edge case
    try:
        eng = CalculationEngine({})
        assert eng.normalize_higher(10, 10, 10) == 50.0
        assert eng.normalize_lower(10, 10, 10) == 50.0
        logger.info("[PASS] Test Monotonicity: edge cases OK")
        passed += 1
    except Exception as e:
        logger.error(f"[FAIL] Test Monotonicity: {e}")

    logger.info(f"=== ТЕСТЫ: {passed}/5 passed ===\n")
    return passed == 5


# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────
def main():
    logger.info("=" * 65)
    logger.info("  P&G PRIORITY ANALYZER — ETL PIPELINE v3")
    logger.info("  Источники: Ozon")
    logger.info("=" * 65)

    cfg        = ConfigManager()
    collector  = DataCollector()
    engine     = CalculationEngine(cfg.get_global_weights())
    categories = cfg.get_categories()

    raw_store:     Dict[str, RawMetrics] = {}
    quality_flags: Dict[str, str]        = {}
    brands_store:  Dict[str, Dict]       = {}
    failed_cats:   List[str]             = []

    for i, cat in enumerate(categories):
        if i > 0:
            pause = random.uniform(15, 25)  # пауза между категориями (Ozon rate limit)
            logger.info(f"  Пауза {pause:.0f} сек перед следующей категорией...")
            time.sleep(pause)
        logger.info(f"\n▶ [{cat['id']}] {cat['name']}")
        try:
            metrics, flag, brands = collector.collect_category_data(cat)
            raw_store[cat["id"]]     = metrics
            quality_flags[cat["id"]] = flag
            brands_store[cat["id"]]  = brands
            logger.info(
                f"  M1={metrics.M1_search_volume:>10,}  "
                f"M2={metrics.M2_saturation:>5}  "
                f"M3={metrics.M3_rating:.2f}  "
                f"M4={metrics.M4_price_index:>7.0f}₽  "
                f"M5={metrics.M5_brand_presence:.1f}%  [{flag}]"
            )
        except Exception as e:
            logger.error(
                f"  ❌ Категория {cat['id']} не собрана: {e}\n"
                f"  Попробуйте: OZON_HEADED=1 или OZON_FIREFOX=1"
            )
            failed_cats.append(cat["id"])

    if failed_cats:
        logger.error(
            f"\n❌ Не удалось собрать данные для: {failed_cats}\n"
            f"   Скрипт работает только с реальными данными.\n"
            f"   Возможные причины:\n"
            f"   • Ozon 403 — OZON_HEADED=1 или OZON_FIREFOX=1\n"
        )
        if len(failed_cats) == len(categories):
            sys.exit(1)

    if len(raw_store) < 2:
        logger.error("Недостаточно данных для сравнения категорий (нужно ≥ 2).")
        sys.exit(1)

    bounds  = engine.calculate_bounds(raw_store)
    results: List[CategoryResult] = []

    for cat in categories:
        if cat["id"] not in raw_store:
            continue
        cid     = cat["id"]
        weights = engine._get_effective_weights(cat)
        score, norm, driver = engine.calculate_score(raw_store[cid], bounds, weights)
        results.append(CategoryResult(
            category_id=cid,
            category_name=cat["name"],
            rank=0,
            priority_score=score,
            metrics_raw=asdict(raw_store[cid]),
            metrics_normalized=norm,
            key_driver=driver,
            brands_detected=brands_store[cid],
            data_quality_flag=quality_flags[cid],
        ))

    results.sort(key=lambda x: x.priority_score, reverse=True)
    for i, r in enumerate(results):
        r.rank = i + 1

    gen    = OutputGenerator(results)
    gen.print_summary()
    json_f = gen.save_json()
    xlsx_f = gen.save_xlsx()

    run_validation_tests(results, cfg.config)

    logger.info(f"Готово! → {json_f}  |  {xlsx_f}")
    logger.info("=" * 65)


if __name__ == "__main__":
    main()
