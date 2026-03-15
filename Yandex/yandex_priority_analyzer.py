"""
Yandex Priority Analyzer — ETL-пайплайн для P&G Russia
Источник данных: Yandex Search (ya.ru)
Метрики: частота упоминания брендов P&G и конкурентов в органической выдаче
(без цены — учитываем только частоту упоминаний)
Запросы: Yandex/queries.txt
Запуск: python yandex_priority_analyzer.py
"""

import atexit
import json
import logging
import os
import re
import sys
import time
import random
from datetime import datetime
from pathlib import Path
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
    logger = logging.getLogger("Yandex_ETL")
    logger.setLevel(logging.INFO)
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter("%(asctime)s  %(message)s", "%H:%M:%S"))
    fh = logging.FileHandler("yandex_etl_errors.log", encoding="utf-8")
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
    M1_queries_count: int
    M2_snippets_count: int
    M3_rating: float  # не используется (0)
    M4_price_index: float  # не используется (0)
    M5_brand_presence: float  # доля упоминаний P&G от всех упоминаний брендов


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
# ПАРСИНГ QUERIES.TXT
# ─────────────────────────────────────────────────────────────────────────────
CATEGORY_MAP = {
    "oral care": "oral_care",
    "baby care": "baby_care",
    "hair care": "hair_care",
}


def load_queries(queries_path: str) -> Dict[str, List[str]]:
    """
    Парсит queries.txt. Формат:
    ORAL CARE:
    запрос 1
    запрос 2
    BABY CARE
    запрос 3
    ...
    """
    path = Path(queries_path)
    if not path.exists():
        logger.error(f"queries.txt не найден: {queries_path}")
        sys.exit(1)

    categories: Dict[str, List[str]] = {}
    current_cat: Optional[str] = None

    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            # Заголовок категории: "ORAL CARE:" или "BABY CARE"
            if re.match(r"^[A-Z\s]+:?\s*$", line, re.I):
                cat_name = re.sub(r":\s*$", "", line).strip().lower()
                cat_id = CATEGORY_MAP.get(cat_name)
                if cat_id:
                    current_cat = cat_id
                    categories[current_cat] = []
            elif current_cat and line:
                categories[current_cat].append(line.strip())

    return categories


# ─────────────────────────────────────────────────────────────────────────────
# HTTP-КЛИЕНТ
# ─────────────────────────────────────────────────────────────────────────────
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36 Edg/121.0.0.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:124.0) Gecko/20100101 Firefox/124.0",
]

TIMEOUT = 30
DELAY_MIN = 3.0
DELAY_MAX = 7.0
PROXY = os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
YANDEX_HEADED = os.environ.get("YANDEX_HEADED", "").strip().lower() in ("1", "true", "yes")
# YANDEX_FIREFOX=1 — Firefox вместо Chromium (часто меньше детектится)
YANDEX_FIREFOX = os.environ.get("YANDEX_FIREFOX", "").strip().lower() in ("1", "true", "yes")
# YANDEX_USER_DATA=./browser_data — сохранять cookies между запусками (решает капчу 1 раз → дальше работает)
YANDEX_USER_DATA = os.environ.get("YANDEX_USER_DATA", "").strip()
# YANDEX_SLOW=1 — увеличенные паузы (15–30 сек) между запросами
YANDEX_SLOW = os.environ.get("YANDEX_SLOW", "").strip().lower() in ("1", "true", "yes")
# QUICK_TEST=1 — ограничить до 2 запросов на категорию (для быстрой проверки)
QUICK_TEST = os.environ.get("QUICK_TEST", "").strip().lower() in ("1", "true", "yes")
# YANDEX_CACHE=0 — отключить кеш (по умолчанию включён)
YANDEX_CACHE = os.environ.get("YANDEX_CACHE", "1").strip().lower() not in ("0", "false", "no")


def make_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(total=1, backoff_factor=2, status_forcelist=[500, 502, 503, 504])
    s.mount("https://", HTTPAdapter(max_retries=retry))
    if PROXY:
        s.proxies = {"http": PROXY, "https": PROXY}
    return s


SESSION = make_session()


# ─────────────────────────────────────────────────────────────────────────────
# ПАРСЕР YANDEX SEARCH (ya.ru)
# ─────────────────────────────────────────────────────────────────────────────
def _yandex_extract_snippets_bs4(html: str) -> List[Dict[str, str]]:
    """Извлекает title и snippet из HTML выдачи Яндекса."""
    if not BS4_AVAILABLE:
        return []
    snippets = []
    try:
        soup = BeautifulSoup(html, "html.parser")
        # Селекторы: .serp-item, li.OrganicTitle, organic__url-text, organic__content-wrapper
        items = (
            soup.select("li.serp-item")
            or soup.select(".serp-item")
            or soup.select("li[data-cid]")
            or soup.select("[class*='serp-item']")
            or soup.select("[class*='Organic']")
        )
        for item in items:
            # Пропускаем рекламу (Промо)
            if item.find(string=re.compile(r"Промо|Реклама", re.I)):
                continue
            title_el = (
                item.select_one("h2.organic__url-text")
                or item.select_one(".organic__url-text")
                or item.select_one("a.organic__url")
                or item.select_one("a[href*='yandex']")
            )
            desc_el = (
                item.select_one("div.organic__content-wrapper")
                or item.select_one(".organic__text")
                or item.select_one(".OrganicTitle-OrganicText")
            )
            title = title_el.get_text(strip=True) if title_el else ""
            desc = desc_el.get_text(strip=True) if desc_el else ""
            text = f"{title} {desc}".strip()
            if len(text) > 10:
                snippets.append({"title": title, "snippet": desc, "text": text})
    except Exception as e:
        logger.warning(f"Yandex BS4 parse: {e}")
    return snippets


def _yandex_extract_from_json(html: str) -> List[Dict[str, str]]:
    """Пытается извлечь результаты из встроенного JSON (state)."""
    snippets = []
    try:
        # Yandex встраивает данные в скрипты
        patterns = [
            r'"title"\s*:\s*"([^"]+)"[^}]*"snippet"\s*:\s*"([^"]*)"',
            r'"passage"\s*:\s*\{[^}]*"text"\s*:\s*"([^"]+)"',
        ]
        for pattern in patterns:
            for m in re.finditer(pattern, html):
                if len(m.groups()) >= 2:
                    title, snippet = m.group(1), m.group(2) if len(m.groups()) > 1 else ""
                    text = f"{title} {snippet}".strip()
                    if len(text) > 10:
                        snippets.append({"title": title, "snippet": snippet, "text": text})
        if snippets:
            return snippets[:50]
    except Exception as e:
        logger.warning(f"Yandex JSON parse: {e}")
    return []


def _is_captcha_page(html: str) -> bool:
    """Проверяет, показана ли страница капчи."""
    markers = [
        "SmartCaptcha",
        "Подтвердите, что запросы отправляли вы",
        "captcha",
        "проверка по картинкам",
        "CheckboxCaptcha",
    ]
    html_lower = html.lower()
    return any(m.lower() in html_lower for m in markers)


# ─────────────────────────────────────────────────────────────────────────────
# ОБЩАЯ СЕССИЯ БРАУЗЕРА (persistent context — меньше капчи)
# ─────────────────────────────────────────────────────────────────────────────
_browser_session: Optional[Any] = None


class YandexBrowserSession:
    """
    Одна сессия браузера для всех запросов. Persistent context сохраняет cookies
    между запусками — решив капчу 1 раз, дальше может не показывать.
    """

    def __init__(self):
        self._playwright = None
        self._context = None
        self._page = None
        self._pw_ctx = None

    def _start(self) -> bool:
        if not PLAYWRIGHT_AVAILABLE:
            return False
        try:
            pw_ctx = sync_playwright()
            if STEALTH_AVAILABLE:
                pw_ctx = Stealth(
                    navigator_languages_override=("ru-RU", "ru"),
                    navigator_platform_override="Win32",
                ).use_sync(pw_ctx)
            self._pw_ctx = pw_ctx
            self._playwright = pw_ctx.__enter__()
            pw = self._playwright

            ua = random.choice(USER_AGENTS)
            user_data_dir = None
            if YANDEX_USER_DATA:
                user_data_dir = str(Path(YANDEX_USER_DATA).resolve())
                Path(user_data_dir).mkdir(parents=True, exist_ok=True)

            if user_data_dir and not YANDEX_FIREFOX:
                launch_opts = dict(
                    headless=not YANDEX_HEADED,
                    user_agent=ua,
                    locale="ru-RU",
                    viewport={"width": 1920, "height": 1080},
                    args=["--disable-blink-features=AutomationControlled"],
                )
                if PROXY:
                    launch_opts["proxy"] = {"server": PROXY}
                if os.name == "nt":
                    launch_opts["channel"] = "msedge"
                try:
                    self._context = pw.chromium.launch_persistent_context(user_data_dir, **launch_opts)
                except Exception:
                    launch_opts.pop("channel", None)
                    self._context = pw.chromium.launch_persistent_context(user_data_dir, **launch_opts)
            elif user_data_dir and YANDEX_FIREFOX:
                ff_opts = dict(
                    headless=not YANDEX_HEADED,
                    user_agent=ua,
                    locale="ru-RU",
                    viewport={"width": 1920, "height": 1080},
                )
                if PROXY:
                    ff_opts["proxy"] = {"server": PROXY}
                self._context = pw.firefox.launch_persistent_context(user_data_dir, **ff_opts)
            else:
                launch_opts = dict(headless=not YANDEX_HEADED)
                if YANDEX_FIREFOX:
                    browser = pw.firefox.launch(**launch_opts)
                else:
                    launch_opts["args"] = [
                        "--disable-blink-features=AutomationControlled",
                        "--no-sandbox",
                        "--disable-dev-shm-usage",
                    ]
                    browser = pw.chromium.launch(**launch_opts)
                ctx_opts = dict(
                    user_agent=ua,
                    locale="ru-RU",
                    viewport={"width": 1920, "height": 1080},
                )
                if PROXY:
                    ctx_opts["proxy"] = {"server": PROXY}
                self._context = browser.new_context(**ctx_opts)

            self._page = self._context.new_page()
            self._warmup()
            return True
        except Exception as e:
            logger.warning(f"YandexBrowserSession start: {e}")
            self.close()
            return False

    def _warmup(self) -> None:
        """Прогрев: посещение главной Яндекса перед поисками."""
        try:
            self._page.goto("https://yandex.ru", wait_until="domcontentloaded", timeout=30000)
            time.sleep(random.uniform(2, 4))
            self._page.mouse.move(random.randint(100, 500), random.randint(100, 500))
            time.sleep(0.5)
        except Exception as e:
            logger.debug(f"Warmup: {e}")

    def search(self, query: str, limit: int = 30) -> List[Dict[str, str]]:
        if self._page is None and not self._start():
            return []
        url = f"https://yandex.ru/search/?text={quote(query)}&lr=84"
        try:
            self._page.goto(url, wait_until="domcontentloaded", timeout=60000)
            time.sleep(random.uniform(1, 2))

            html = self._page.content()
            if _is_captcha_page(html) and YANDEX_HEADED:
                logger.info("  Обнаружена капча. Решите её в открытом окне. Ожидание 45 сек...")
                time.sleep(45)
                html = self._page.content()
                if _is_captcha_page(html):
                    logger.warning("  Капча не решена. Пропуск запроса.")
                    return []

            snippets = _yandex_extract_snippets_bs4(html)
            if not snippets:
                snippets = _yandex_extract_from_json(html)
            return snippets[:limit]
        except Exception as e:
            logger.warning(f"YandexBrowserSession search: {e}")
            return []

    def close(self) -> None:
        try:
            if self._context:
                self._context.close()
        except Exception:
            pass
        try:
            if self._pw_ctx:
                self._pw_ctx.__exit__(None, None, None)
        except Exception:
            pass
        self._context = None
        self._page = None
        self._pw_ctx = None


def _get_browser_session() -> Optional[YandexBrowserSession]:
    global _browser_session
    if _browser_session is None and PLAYWRIGHT_AVAILABLE:
        _browser_session = YandexBrowserSession()
        atexit.register(lambda: _browser_session.close() if _browser_session else None)
    return _browser_session


def _yandex_scrape_playwright(query: str, limit: int = 30) -> List[Dict[str, str]]:
    """Скрейпинг Yandex через Playwright (общая сессия для всех запросов)."""
    session = _get_browser_session()
    if session:
        return session.search(query, limit)
    return []


# ─────────────────────────────────────────────────────────────────────────────
# КЕШ ЗАПРОСОВ
# ─────────────────────────────────────────────────────────────────────────────
def _get_cache_path() -> Path:
    return Path(__file__).parent / "yandex_cache.json"


def _load_cache() -> Dict[str, List[Dict[str, str]]]:
    """Загружает кеш из файла."""
    path = _get_cache_path()
    if not path.exists():
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data.get("results", {})
    except Exception as e:
        logger.warning(f"Ошибка загрузки кеша: {e}")
        return {}


def _save_cache(cache: Dict[str, List[Dict[str, str]]]) -> None:
    """Сохраняет кеш в файл."""
    path = _get_cache_path()
    try:
        data = {
            "meta": {"version": 1, "updated_at": datetime.now().isoformat()},
            "results": cache,
        }
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.warning(f"Ошибка сохранения кеша: {e}")


def _yandex_scrape_requests(query: str, limit: int = 30) -> List[Dict[str, str]]:
    """Fallback: requests (может вернуть капчу)."""
    url = f"https://yandex.ru/search/?text={quote(query)}&lr=84"
    headers = {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "ru-RU,ru;q=0.9",
        "Referer": "https://yandex.ru/",
    }
    try:
        resp = SESSION.get(url, headers=headers, timeout=TIMEOUT)
        resp.raise_for_status()
        snippets = _yandex_extract_snippets_bs4(resp.text)
        if not snippets:
            snippets = _yandex_extract_from_json(resp.text)
        return snippets[:limit]
    except Exception as e:
        logger.warning(f"Yandex requests: {e}")
        return []


def yandex_search(query: str, limit: int = 30, max_retries: int = 2) -> List[Dict[str, str]]:
    """Поиск в Яндексе: кеш → Playwright → requests."""
    q = query.strip()
    if YANDEX_CACHE:
        cache = _load_cache()
        if q in cache and cache[q]:
            logger.info(f"  Yandex (кеш): '{q}' → {len(cache[q])} сниппетов")
            return cache[q][:limit]

    snippets: List[Dict[str, str]] = []
    for attempt in range(max_retries + 1):
        if attempt > 0:
            logger.info(f"  Повтор {attempt}/{max_retries} для '{q}'...")
        if PLAYWRIGHT_AVAILABLE:
            snippets = _yandex_scrape_playwright(q, limit)
            if snippets:
                logger.info(f"  Yandex (Playwright): '{q}' → {len(snippets)} сниппетов")
                break
        snippets = _yandex_scrape_requests(q, limit)
        if snippets:
            logger.info(f"  Yandex (requests): '{q}' → {len(snippets)} сниппетов")
            break
    else:
        logger.warning(f"  Yandex: не удалось получить результаты для '{q}' после {max_retries + 1} попыток")

    if YANDEX_CACHE and snippets:
        cache = _load_cache()
        cache[q] = snippets
        _save_cache(cache)

    return snippets[:limit]


# ─────────────────────────────────────────────────────────────────────────────
# ПОДСЧЁТ УПОМИНАНИЙ БРЕНДОВ
# ─────────────────────────────────────────────────────────────────────────────
def count_brand_mentions(
    snippets: List[Dict[str, str]],
    pg_brands: List[str],
    competitor_brands: List[str],
) -> Tuple[int, int, Dict[str, List[str]]]:
    """
    Считает упоминания P&G и конкурентов в тексте сниппетов.
    Возвращает: (pg_mentions, competitor_mentions, brands_detected)
    """
    pg_lower = [b.lower() for b in pg_brands if len(b) > 2]
    comp_lower = [b.lower() for b in competitor_brands if len(b) > 2]
    all_brands_sorted = sorted(
        set(pg_brands + competitor_brands),
        key=lambda x: len(x),
        reverse=True,
    )
    pg_count = 0
    comp_count = 0
    pg_set: set = set()
    comp_set: set = set()

    for s in snippets:
        text = (s.get("text") or s.get("title", "") + " " + s.get("snippet", "")).lower()
        if not text:
            continue
        for brand in all_brands_sorted:
            bl = brand.lower()
            if bl in text or (len(bl) > 3 and re.search(rf"\b{re.escape(bl)}\b", text, re.I)):
                if any(pg in bl or bl in pg for pg in pg_lower if len(pg) > 2):
                    pg_count += 1
                    pg_set.add(brand)
                    break
                elif any(c in bl or bl in c for c in comp_lower if len(c) > 2):
                    comp_count += 1
                    comp_set.add(brand)
                    break

    return pg_count, comp_count, {
        "pg": sorted(pg_set),
        "competitors": sorted(comp_set),
    }


# ─────────────────────────────────────────────────────────────────────────────
# CONFIG MANAGER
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
            logger.error(f"CONFIG_LOAD - FileNotFoundError: {self.config_path}")
            sys.exit(1)
        except json.JSONDecodeError:
            logger.error("CONFIG_LOAD - JSONDecodeError")
            sys.exit(1)

    def get_category(self, cat_id: str) -> Optional[Dict]:
        for c in self.config.get("categories", []):
            if c.get("id") == cat_id:
                return c
        return None

    def get_global_weights(self) -> Dict[str, float]:
        return self.config.get("global_weights", {})


# ─────────────────────────────────────────────────────────────────────────────
# DATA COLLECTOR
# ─────────────────────────────────────────────────────────────────────────────
class DataCollector:
    def __init__(self, config: ConfigManager):
        self.config = config

    def collect_category_data(
        self,
        cat_id: str,
        queries: List[str],
    ) -> Tuple[RawMetrics, str, Dict[str, List[str]]]:
        cat_config = self.config.get_category(cat_id)
        if not cat_config:
            pg_brands = []
            competitor_brands = []
        else:
            pg_brands = cat_config.get("pg_brands", [])
            competitor_brands = cat_config.get("competitor_brands", [])

        all_snippets: List[Dict[str, str]] = []
        quality_flag = "OK"

        for i, q in enumerate(queries):
            q_stripped = q.strip()
            if i > 0:
                cache = _load_cache() if YANDEX_CACHE else {}
                if q_stripped not in cache or not cache.get(q_stripped):
                    time.sleep(random.uniform(1, 7))
            snippets = yandex_search(q, limit=30)
            all_snippets.extend(snippets)

        if len(all_snippets) < 3:
            quality_flag = "WARNING_LOW_DATA"
            logger.warning(f"  [{cat_id}] Мало сниппетов: {len(all_snippets)}")

        pg_mentions, comp_mentions, brands_detected = count_brand_mentions(
            all_snippets, pg_brands, competitor_brands
        )
        total_mentions = pg_mentions + comp_mentions
        m5 = (
            round(pg_mentions / total_mentions * 100, 2)
            if total_mentions > 0
            else 0.0
        )

        raw = {
            "M1_queries_count": len(queries),
            "M2_snippets_count": len(all_snippets),
            "M3_rating": 0.0,
            "M4_price_index": 0.0,
            "M5_brand_presence": m5,
        }

        logger.info(
            f"  [{cat_id}] Запросов: {len(queries)}  "
            f"Сниппетов: {len(all_snippets)}  "
            f"P&G упоминаний: {pg_mentions}  "
            f"Конкуренты: {comp_mentions}  "
            f"M5: {m5:.1f}%  "
            f"PG={brands_detected['pg']}"
        )

        return RawMetrics(**raw), quality_flag, brands_detected


# ─────────────────────────────────────────────────────────────────────────────
# CALCULATION ENGINE (адаптирован под Yandex — без M3, M4)
# ─────────────────────────────────────────────────────────────────────────────
class CalculationEngine:
    def __init__(self, global_weights: Dict[str, float]):
        self.global_weights = global_weights
        # Для Yandex: M3, M4 не используются — веса перераспределяем на M1, M2, M5
        self.ya_weights = {
            "M1_queries_count": global_weights.get("M1_search_volume", 0.35),
            "M2_snippets_count": global_weights.get("M2_saturation", 0.25),
            "M3_rating": 0.0,
            "M4_price_index": 0.0,
            "M5_brand_presence": global_weights.get("M5_brand_presence", 0.40),
        }
        total = sum(self.ya_weights.values())
        if total > 0:
            for k in self.ya_weights:
                self.ya_weights[k] /= total

    def _get_effective_weights(self, category_config: Optional[Dict]) -> Dict[str, float]:
        w = self.ya_weights.copy()
        if category_config and category_config.get("weight_override"):
            override = category_config["weight_override"]
            if "M1_search_volume" in override:
                w["M1_queries_count"] = override["M1_search_volume"]
            if "M2_saturation" in override:
                w["M2_snippets_count"] = override["M2_saturation"]
            if "M5_brand_presence" in override:
                w["M5_brand_presence"] = override["M5_brand_presence"]
        return w

    @staticmethod
    def normalize_higher(value: float, min_val: float, max_val: float) -> float:
        if max_val == min_val:
            return 50.0
        return max(0.0, min(100.0, (value - min_val) / (max_val - min_val) * 100))

    def calculate_bounds(self, all_raw: Dict[str, RawMetrics]) -> Dict[str, Dict]:
        keys = ["M1_queries_count", "M2_snippets_count", "M5_brand_presence"]
        return {
            k: {
                "min": min(getattr(d, k) for d in all_raw.values()),
                "max": max(getattr(d, k) for d in all_raw.values()),
            }
            for k in keys
        }

    def calculate_score(
        self,
        raw: RawMetrics,
        bounds: Dict[str, Dict],
        weights: Dict[str, float],
    ) -> Tuple[float, Dict[str, float], str]:
        key_map = {
            "M1_queries_count": "M1",
            "M2_snippets_count": "M2",
            "M5_brand_presence": "M5",
        }
        normalized: Dict[str, float] = {}
        contributions: Dict[str, float] = {}
        score = 0.0

        for raw_key, short in key_map.items():
            value = getattr(raw, raw_key)
            b = bounds.get(raw_key, {"min": 0, "max": 100})
            norm = self.normalize_higher(value, b["min"], b["max"])
            normalized[short] = round(norm, 2)
            w = weights.get(raw_key, 0.33)
            contributions[raw_key] = norm * w
            score += norm * w

        driver = max(contributions, key=contributions.get) if contributions else "M5_brand_presence"
        return round(score, 2), normalized, driver


# ─────────────────────────────────────────────────────────────────────────────
# OUTPUT GENERATOR
# ─────────────────────────────────────────────────────────────────────────────
class OutputGenerator:
    def __init__(self, results: List[CategoryResult]):
        self.results = results
        self.ts = datetime.now().strftime("%Y%m%d_%H%M%S")

    def save_json(self, filename: str = None) -> str:
        fn = filename or f"yandex_output_{self.ts}.json"
        out = {
            "meta": {
                "generated_at": datetime.now().isoformat(),
                "source": "Yandex Search (ya.ru)",
                "data_sources": ["Yandex Search organic results"],
            },
            "results": [
                {
                    "category_id": r.category_id,
                    "category_name": r.category_name,
                    "rank": r.rank,
                    "priority_score": r.priority_score,
                    "metrics": {
                        "raw": r.metrics_raw,
                        "normalized": r.metrics_normalized,
                    },
                    "key_driver": r.key_driver,
                    "brands_detected": r.brands_detected,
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
        fn = filename or f"yandex_report_{self.ts}.xlsx"
        rows = [
            {
                "Rank": r.rank,
                "Category ID": r.category_id,
                "Category Name": r.category_name,
                "Priority Score": r.priority_score,
                "Key Driver": r.key_driver,
                "Quality Flag": r.data_quality_flag,
                "M1 Queries": r.metrics_raw.get("M1_queries_count"),
                "M1 Norm": r.metrics_normalized.get("M1"),
                "M2 Snippets": r.metrics_raw.get("M2_snippets_count"),
                "M2 Norm": r.metrics_normalized.get("M2"),
                "M5 Brand Presence (%)": r.metrics_raw.get("M5_brand_presence"),
                "M5 Norm": r.metrics_normalized.get("M5"),
                "PG Brands": ", ".join(r.brands_detected.get("pg", [])),
                "Competitor Brands": ", ".join(r.brands_detected.get("competitors", [])),
            }
            for r in self.results
        ]
        pd.DataFrame(rows).sort_values("Rank").to_excel(fn, index=False)
        logger.info(f"✅ XLSX saved: {fn}")
        return fn

    def print_summary(self):
        logger.info("\n" + "=" * 65)
        logger.info("  ИТОГОВЫЙ РЕЙТИНГ КАТЕГОРИЙ P&G (Yandex Search)")
        logger.info("=" * 65)
        for r in self.results:
            zone = (
                "🟢 ЗЕЛЁНАЯ"
                if r.priority_score >= 80
                else ("🟡 ЖЁЛТАЯ" if r.priority_score >= 50 else "🔴 КРАСНАЯ")
            )
            pg = ", ".join(r.brands_detected.get("pg", [])) or "не обнаружены"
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
# MAIN
# ─────────────────────────────────────────────────────────────────────────────
def main():
    script_dir = Path(__file__).parent
    queries_path = script_dir / "queries.txt"
    config_path = script_dir / "config.json"

    logger.info("=" * 65)
    logger.info("  P&G YANDEX PRIORITY ANALYZER — ETL PIPELINE")
    logger.info("  Источник: Yandex Search (ya.ru)")
    if YANDEX_CACHE:
        cache = _load_cache()
        logger.info(f"  Кеш: включён ({len(cache)} запросов в yandex_cache.json)")
    else:
        logger.info("  Кеш: отключён")
    if QUICK_TEST:
        logger.info("  [QUICK_TEST] Ограничено до 2 запросов на категорию")
    logger.info("=" * 65)

    categories_queries = load_queries(str(queries_path))
    if not categories_queries:
        logger.error("Нет категорий в queries.txt")
        sys.exit(1)

    os.chdir(script_dir)
    cfg = ConfigManager(str(config_path))
    collector = DataCollector(cfg)
    engine = CalculationEngine(cfg.get_global_weights())

    raw_store: Dict[str, RawMetrics] = {}
    quality_flags: Dict[str, str] = {}
    brands_store: Dict[str, Dict] = {}
    cat_names: Dict[str, str] = {
        "oral_care": "Oral Care",
        "baby_care": "Baby Care",
        "hair_care": "Hair Care",
    }

    for idx, (cat_id, queries) in enumerate(categories_queries.items()):
        if not queries:
            continue
        if QUICK_TEST:
            queries = queries[:2]
        cat_config = cfg.get_category(cat_id)
        cat_name = (cat_config.get("name") if cat_config else None) or cat_names.get(cat_id, cat_id)
        logger.info(f"\n▶ [{cat_id}] {cat_name} — {len(queries)} запросов")
        try:
            metrics, flag, brands = collector.collect_category_data(cat_id, queries)
            raw_store[cat_id] = metrics
            quality_flags[cat_id] = flag
            brands_store[cat_id] = brands
        except Exception as e:
            logger.error(f"  ❌ Категория {cat_id} не собрана: {e}")
            continue

    if len(raw_store) < 1:
        logger.error("Не удалось собрать данные ни для одной категории.")
        sys.exit(1)

    bounds = engine.calculate_bounds(raw_store)
    results: List[CategoryResult] = []

    for cat_id in raw_store:
        cat_config = cfg.get_category(cat_id)
        cat_name = (cat_config.get("name") if cat_config else None) or cat_names.get(cat_id, cat_id)
        weights = engine._get_effective_weights(cat_config)
        score, norm, driver = engine.calculate_score(raw_store[cat_id], bounds, weights)
        results.append(
            CategoryResult(
                category_id=cat_id,
                category_name=cat_name,
                rank=0,
                priority_score=score,
                metrics_raw=asdict(raw_store[cat_id]),
                metrics_normalized=norm,
                key_driver=driver,
                brands_detected=brands_store[cat_id],
                data_quality_flag=quality_flags[cat_id],
            )
        )

    results.sort(key=lambda x: x.priority_score, reverse=True)
    for i, r in enumerate(results):
        r.rank = i + 1

    gen = OutputGenerator(results)
    gen.print_summary()
    json_f = gen.save_json()
    xlsx_f = gen.save_xlsx()

    if _browser_session:
        _browser_session.close()

    logger.info(f"Готово! → {json_f}  |  {xlsx_f}")
    logger.info("=" * 65)


if __name__ == "__main__":
    main()
