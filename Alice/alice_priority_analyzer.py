"""
Alice Priority Analyzer — ETL-пайплайн для P&G Russia
Источник данных: ответы нейросети Алиса в Поиске Яндекса (вкладка «Алиса»)
Метрики: частота упоминания брендов P&G и конкурентов в ответах Алисы
Запросы: Alice/queries.txt
Запуск: python alice_priority_analyzer.py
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


# ─────────────────────────────────────────────────────────────────────────────
# ЛОГГЕР
# ─────────────────────────────────────────────────────────────────────────────
def setup_logging():
    logger = logging.getLogger("Alice_ETL")
    logger.setLevel(logging.INFO)
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter("%(asctime)s  %(message)s", "%H:%M:%S"))
    fh = logging.FileHandler("alice_etl_errors.log", encoding="utf-8")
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
    top_brands_by_proximity: List[str]  # топ марок по близости упоминания в тексте
    pg_rank_in_top: Optional[int]  # место P&G в этом топе (1 = первое)


# ─────────────────────────────────────────────────────────────────────────────
# ПАРСИНГ QUERIES.TXT
# ─────────────────────────────────────────────────────────────────────────────
CATEGORY_MAP = {
    "oral care": "oral_care",
    "baby care": "baby_care",
    "hair care": "hair_care",
}


def load_queries(queries_path: str) -> Dict[str, List[str]]:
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
# КОНФИГУРАЦИЯ
# ─────────────────────────────────────────────────────────────────────────────
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:124.0) Gecko/20100101 Firefox/124.0",
]
PROXY = os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
ALICE_HEADED = os.environ.get("ALICE_HEADED", "").strip().lower() in ("1", "true", "yes")
ALICE_FIREFOX = os.environ.get("ALICE_FIREFOX", "").strip().lower() in ("1", "true", "yes")
ALICE_USER_DATA = os.environ.get("ALICE_USER_DATA", "").strip()
ALICE_CACHE = os.environ.get("ALICE_CACHE", "1").strip().lower() not in ("0", "false", "no")
QUICK_TEST = os.environ.get("QUICK_TEST", "").strip().lower() in ("1", "true", "yes")
ALICE_WAIT_SEC = int(os.environ.get("ALICE_WAIT_SEC", "25"))
ALICE_RESPONSES_FILE = "alice_responses.txt"


# ─────────────────────────────────────────────────────────────────────────────
# ЗАПИСЬ ОТВЕТОВ В ФАЙЛ
# ─────────────────────────────────────────────────────────────────────────────
def append_response_to_file(query: str, text: str, category_id: str = "") -> None:
    """Добавляет ответ Алисы в единый файл alice_responses.txt."""
    try:
        with open(ALICE_RESPONSES_FILE, "a", encoding="utf-8") as f:
            ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            header = f"\n{'='*80}\nЗапрос: {query}\nКатегория: {category_id}\nВремя: {ts}\n{'='*80}\n"
            f.write(header)
            f.write(text.strip())
            f.write("\n")
    except Exception as e:
        logger.warning(f"Не удалось записать ответ в {ALICE_RESPONSES_FILE}: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# ИЗВЛЕЧЕНИЕ ОТВЕТА АЛИСЫ — ОТ СТАРТОВОЙ ДО КОНЕЧНОЙ МЕТКИ
# ─────────────────────────────────────────────────────────────────────────────
def _extract_alice_answer_only(raw: str) -> str:
    """Берёт весь текст от стартовой метки до конечной (без фильтра промо)."""
    if not raw or len(raw.strip()) < 20:
        return ""

    # Стартовая метка — берём текст после неё
    for marker in ("Содержимое ответа", "Алиса AI"):
        if marker in raw:
            idx = raw.find(marker)
            raw = raw[idx + len(marker):].lstrip()
            break

    # Конечная метка — обрезаем по ней
    for end_marker in ("Оценить ответ", "промо\nПодробнее", "\nпромо\n"):
        if end_marker in raw:
            raw = raw.split(end_marker)[0].strip()
            break

    return raw.strip()


# ─────────────────────────────────────────────────────────────────────────────
# СЕССИЯ БРАУЗЕРА ДЛЯ АЛИСЫ
# ─────────────────────────────────────────────────────────────────────────────
_browser_session: Optional[Any] = None


class AliceBrowserSession:
    """
    Сессия браузера для получения ответов Алисы.
    Переход на вкладку «Алиса» и ожидание генерации ответа.
    """

    def __init__(self):
        self._playwright = None
        self._context = None
        self._page = None
        self._pw_ctx = None
        self._alice_responses: List[str] = []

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
            if ALICE_USER_DATA:
                user_data_dir = str(Path(ALICE_USER_DATA).resolve())
                Path(user_data_dir).mkdir(parents=True, exist_ok=True)

            if user_data_dir and not ALICE_FIREFOX:
                launch_opts = dict(
                    headless=not ALICE_HEADED,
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
            elif user_data_dir and ALICE_FIREFOX:
                ff_opts = dict(
                    headless=not ALICE_HEADED,
                    user_agent=ua,
                    locale="ru-RU",
                    viewport={"width": 1920, "height": 1080},
                )
                if PROXY:
                    ff_opts["proxy"] = {"server": PROXY}
                self._context = pw.firefox.launch_persistent_context(user_data_dir, **ff_opts)
            else:
                launch_opts = dict(headless=not ALICE_HEADED)
                browser = pw.firefox.launch(**launch_opts) if ALICE_FIREFOX else pw.chromium.launch(
                    **{**launch_opts, "args": ["--disable-blink-features=AutomationControlled", "--no-sandbox"]}
                )
                ctx_opts = dict(user_agent=ua, locale="ru-RU", viewport={"width": 1920, "height": 1080})
                if PROXY:
                    ctx_opts["proxy"] = {"server": PROXY}
                self._context = browser.new_context(**ctx_opts)

            self._page = self._context.new_page()
            self._warmup()
            return True
        except Exception as e:
            logger.warning(f"AliceBrowserSession start: {e}")
            self.close()
            return False

    def _warmup(self) -> None:
        try:
            self._page.goto("https://yandex.ru", wait_until="domcontentloaded", timeout=30000)
            time.sleep(random.uniform(2, 4))
        except Exception as e:
            logger.debug(f"Warmup: {e}")

    def get_alice_response(self, query: str, index: Optional[int] = None, total: Optional[int] = None) -> str:
        """Переход на поиск, клик по вкладке Алиса, ожидание и извлечение ответа."""
        if self._page is None and not self._start():
            return ""

        self._alice_responses = []
        url = f"https://yandex.ru/search/?text={quote(query)}&lr=84"
        try:
            self._page.goto(url, wait_until="domcontentloaded", timeout=60000)
            time.sleep(random.uniform(2, 4))

            # Перехват API neuralsearch (get_fresh_message) — основной источник ответа Алисы
            def on_response(response):
                try:
                    rurl = response.url.lower()
                    if "neuralsearch" in rurl and "get_fresh_message" in rurl and response.status == 200:
                        try:
                            body = response.json()
                            text = body.get("TargetMarkdownText") or ""
                            if isinstance(text, str) and len(text) > 50:
                                self._alice_responses.append(text)
                        except Exception:
                            pass
                except Exception:
                    pass

            self._page.on("response", on_response)

            # Клик по вкладке «Алиса» — до 3 попыток с паузой 1 сек
            alice_selectors = [
                'a:has-text("Алиса")',
                'button:has-text("Алиса")',
                '[role="tab"]:has-text("Алиса")',
                'text=Поиск с Алисой',
            ]
            clicked = False
            for attempt in range(3):
                for sel in alice_selectors:
                    try:
                        el = self._page.locator(sel).first
                        if el.count() > 0:
                            el.click(timeout=5000)
                            clicked = True
                            break
                    except Exception:
                        pass
                if clicked:
                    break
                if attempt < 2:
                    time.sleep(1)

            if not clicked:
                logger.warning("  Вкладка Алиса не найдена (3 попытки)")
                return ""

            # Ожидание генерации ответа
            idx_str = f" [{index}/{total}]" if index and total else ""
            logger.info(f"  Ожидание ответа Алисы ({ALICE_WAIT_SEC} сек){idx_str}...")
            time.sleep(ALICE_WAIT_SEC)

            # Сначала из перехваченных API neuralsearch (стриминг — берём самый полный)
            text = ""
            if self._alice_responses:
                text = max(self._alice_responses, key=len)

            # Если не получили — извлекаем из DOM
            if not text or len(text) < 50:
                text = self._extract_alice_response()

            # Убираем промо, оставляем только ответ Алисы
            text = _extract_alice_answer_only(text)
            if not text or len(text) < 30:
                idx_str = f" [{index}/{total}]" if index and total else ""
                logger.warning(f"  Не удалось найти ответ Алисы{idx_str} для запроса: '{query}'")
            return text
        except Exception as e:
            logger.warning(f"AliceBrowserSession get_alice_response: {e}")
            return ""

    def _extract_text_from_alice_json(self, data: Any) -> str:
        """Рекурсивно извлекает текст из JSON-ответа API Алисы."""
        parts = []
        if isinstance(data, dict):
            for k, v in data.items():
                if k in ("text", "message", "content", "body", "answer", "response"):
                    if isinstance(v, str) and len(v) > 20:
                        parts.append(v)
                    elif isinstance(v, list):
                        for item in v:
                            if isinstance(item, str) and len(item) > 20:
                                parts.append(item)
                else:
                    parts.append(self._extract_text_from_alice_json(v))
        elif isinstance(data, list):
            for item in data:
                parts.append(self._extract_text_from_alice_json(item))
        return "\n".join(p for p in parts if p)

    def _extract_alice_response(self) -> str:
        """Извлекает текст ответа Алисы из DOM (структура из сохранённой страницы Яндекса)."""
        parts = []

        # Селекторы из HTML «зубная паста — Яндекс»: FuturisMarkdown — контент ответа Алисы
        selectors = [
            ".Futuris-RequestResponsePair .FuturisGPTMessage",
            ".FuturisGPTMessage .FuturisMarkdown",
            ".FuturisMarkdown",
            ".FuturisMarkdown-Paragraph",
            "ul.FuturisMarkdown-UnorderedList",
            "[class*='FuturisMarkdown']",
            '[class*="alice"] [class*="message"]',
            '[class*="alice"] [class*="answer"]',
            '[class*="MessageBubble"]',
            '[class*="Futuris"]',
            'article',
            'div[class*="Answer"]',
        ]

        for sel in selectors:
            try:
                els = self._page.locator(sel).all()
                for el in els[:10]:
                    t = el.inner_text().strip() if el else ""
                    if len(t) > 30 and "Алиса" not in t[:50] and "Войти" not in t:
                        parts.append(t)
            except Exception:
                pass

        # Fallback: вся страница
        if not parts:
            try:
                main = self._page.locator("main, [role='main'], #content").first
                if main.count() > 0:
                    full = main.inner_text()
                    if len(full) > 100:
                        parts.append(full)
            except Exception:
                pass

        # Убираем дубликаты
        seen = set()
        result_parts = []
        for p in parts:
            key = p[:100]
            if key not in seen and len(p) > 50:
                seen.add(key)
                result_parts.append(p)

        return "\n\n".join(result_parts) if result_parts else ""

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


def _get_browser_session() -> Optional[AliceBrowserSession]:
    global _browser_session
    if _browser_session is None and PLAYWRIGHT_AVAILABLE:
        _browser_session = AliceBrowserSession()
        atexit.register(lambda: _browser_session.close() if _browser_session else None)
    return _browser_session


# ─────────────────────────────────────────────────────────────────────────────
# КЕШ
# ─────────────────────────────────────────────────────────────────────────────
def _get_cache_path() -> Path:
    return Path(__file__).parent / "alice_cache.json"


def _load_cache() -> Dict[str, str]:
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


def _save_cache(cache: Dict[str, str]) -> None:
    path = _get_cache_path()
    try:
        data = {"meta": {"version": 1, "updated_at": datetime.now().isoformat()}, "results": cache}
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.warning(f"Ошибка сохранения кеша: {e}")


def alice_search(
    query: str,
    index: Optional[int] = None,
    total: Optional[int] = None,
    cache: Optional[Dict[str, str]] = None,
) -> str:
    """Получить ответ Алисы на запрос. cache — общий кеш на весь запуск (передаётся из main)."""
    q = query.strip()
    idx_str = f" [{index}/{total}]" if index and total else ""
    cache_to_use = cache if cache is not None else (_load_cache() if ALICE_CACHE else {})
    if ALICE_CACHE and cache_to_use and q in cache_to_use and cache_to_use[q]:
        logger.info(f"  Alice (кеш){idx_str}: '{q}'")
        return cache_to_use[q]

    if ALICE_CACHE and cache_to_use and (q not in cache_to_use or not cache_to_use.get(q)):
        logger.info(f"  Запрос не в кеше{idx_str}: '{q}'")
    session = _get_browser_session()
    text = ""
    if session:
        text = session.get_alice_response(q, index, total)
        if text:
            logger.info(f"  Alice{idx_str}: '{q}' → {len(text)} символов")

    if ALICE_CACHE and text:
        cache_to_use[q] = text
        _save_cache(cache_to_use)

    return text


# ─────────────────────────────────────────────────────────────────────────────
# ТОП МАРОК ПО БЛИЗОСТИ УПОМИНАНИЯ И МЕСТО P&G
# ─────────────────────────────────────────────────────────────────────────────
def build_top_brands_by_proximity(
    texts: List[str],
    pg_brands: List[str],
    competitor_brands: List[str],
) -> Tuple[List[str], Optional[int]]:
    """
    Строит топ марок по среднему положению первого упоминания в каждой выдаче.
    Для каждой выдачи — позиция первого вхождения, затем среднее по всем выдачам.
    Возвращает: (топ марок по порядку, место P&G в топе или None).
    """
    texts = [t for t in texts if t and len(t.strip()) > 0]
    if not texts:
        return [], None

    all_brands = sorted(set(pg_brands + competitor_brands), key=lambda x: len(x), reverse=True)
    pg_lower = {b.lower() for b in pg_brands if len(b) > 2}

    # Для каждого бренда — список позиций по выдачам (нормализованных длиной текста)
    brand_positions: Dict[str, List[float]] = {}
    for brand in all_brands:
        bl = brand.lower()
        if len(bl) < 3:
            continue
        positions = []
        for text in texts:
            text_lower = text.lower()
            match = re.search(rf"\b{re.escape(bl)}\b", text_lower, re.I)
            if not match and bl in text_lower:
                match = re.search(re.escape(bl), text_lower, re.I)
            if match:
                # Нормализуем позицией в тексте (0 = начало, 1 = конец)
                norm = match.start() / len(text) if len(text) > 0 else 0
                positions.append(norm)
        if positions:
            brand_positions[brand] = positions

    if not brand_positions:
        return [], None

    # Средняя нормализованная позиция по выдачам (меньше = раньше = выше в топе)
    brand_avg_pos: Dict[str, float] = {
        b: sum(positions) / len(positions) for b, positions in brand_positions.items()
    }
    top_brands = [b for b, _ in sorted(brand_avg_pos.items(), key=lambda x: x[1])]

    # Место P&G в топе (1-based)
    pg_rank = None
    for i, brand in enumerate(top_brands, 1):
        if brand.lower() in pg_lower:
            pg_rank = i
            break

    return top_brands, pg_rank


# ─────────────────────────────────────────────────────────────────────────────
# ПОДСЧЁТ УПОМИНАНИЙ БРЕНДОВ
# ─────────────────────────────────────────────────────────────────────────────
def count_brand_mentions(
    texts: List[str],
    pg_brands: List[str],
    competitor_brands: List[str],
) -> Tuple[int, int, Dict[str, List[str]]]:
    pg_lower = [b.lower() for b in pg_brands if len(b) > 2]
    comp_lower = [b.lower() for b in competitor_brands if len(b) > 2]
    all_brands_sorted = sorted(set(pg_brands + competitor_brands), key=lambda x: len(x), reverse=True)
    pg_count = 0
    comp_count = 0
    pg_set: set = set()
    comp_set: set = set()

    for text in texts:
        if not text:
            continue
        text_lower = text.lower()
        for brand in all_brands_sorted:
            bl = brand.lower()
            if bl in text_lower or (len(bl) > 3 and re.search(rf"\b{re.escape(bl)}\b", text_lower, re.I)):
                if any(pg in bl or bl in pg for pg in pg_lower if len(pg) > 2):
                    pg_count += 1
                    pg_set.add(brand)
                    break
                elif any(c in bl or bl in c for c in comp_lower if len(c) > 2):
                    comp_count += 1
                    comp_set.add(brand)
                    break

    return pg_count, comp_count, {"pg": sorted(pg_set), "competitors": sorted(comp_set)}


# ─────────────────────────────────────────────────────────────────────────────
# CONFIG / DATA COLLECTOR / ENGINE / OUTPUT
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


class DataCollector:
    def __init__(self, config: ConfigManager):
        self.config = config

    def collect_category_data(
        self,
        cat_id: str,
        queries: List[str],
        cache: Optional[Dict[str, str]] = None,
    ) -> Tuple[RawMetrics, str, Dict[str, List[str]], List[str], Optional[int]]:
        cat_config = self.config.get_category(cat_id)
        pg_brands = cat_config.get("pg_brands", []) if cat_config else []
        competitor_brands = cat_config.get("competitor_brands", []) if cat_config else []

        responses: List[str] = []
        cache = cache if cache is not None else (_load_cache() if ALICE_CACHE else {})

        for i, q in enumerate(queries):
            q_stripped = q.strip()
            if i > 0 and (q_stripped not in cache or not cache.get(q_stripped)):
                time.sleep(random.uniform(1, 7))
            text = alice_search(q, index=i + 1, total=len(queries), cache=cache)
            if text:
                responses.append(text)
                append_response_to_file(q_stripped, text, cat_id)

        quality_flag = "OK"
        if len(responses) < 2:
            quality_flag = "WARNING_LOW_DATA"

        pg_mentions, comp_mentions, brands_detected = count_brand_mentions(
            responses, pg_brands, competitor_brands
        )
        total_mentions = pg_mentions + comp_mentions
        m5 = round(pg_mentions / total_mentions * 100, 2) if total_mentions > 0 else 0.0

        top_brands, pg_rank = build_top_brands_by_proximity(
            responses, pg_brands, competitor_brands
        )

        raw = {
            "M1_queries_count": len(queries),
            "M2_snippets_count": len(responses),
            "M3_rating": 0.0,
            "M4_price_index": 0.0,
            "M5_brand_presence": m5,
        }

        logger.info(
            f"  [{cat_id}] Запросов: {len(queries)}  Ответов: {len(responses)}  "
            f"P&G: {pg_mentions}  Конкуренты: {comp_mentions}  M5: {m5:.1f}%  PG={brands_detected['pg']}  "
            f"Топ по близости: {top_brands[:5]}{'...' if len(top_brands) > 5 else ''}  P&G место: {pg_rank}"
        )
        return RawMetrics(**raw), quality_flag, brands_detected, top_brands, pg_rank


class CalculationEngine:
    def __init__(self, global_weights: Dict[str, float]):
        self.weights = {
            "M1_queries_count": global_weights.get("M1_search_volume", 0.35),
            "M2_snippets_count": global_weights.get("M2_saturation", 0.25),
            "M5_brand_presence": global_weights.get("M5_brand_presence", 0.40),
        }

    def _get_effective_weights(self, cat_config: Optional[Dict]) -> Dict[str, float]:
        w = self.weights.copy()
        if cat_config and cat_config.get("weight_override"):
            o = cat_config["weight_override"]
            if "M1_search_volume" in o:
                w["M1_queries_count"] = o["M1_search_volume"]
            if "M2_saturation" in o:
                w["M2_snippets_count"] = o["M2_saturation"]
            if "M5_brand_presence" in o:
                w["M5_brand_presence"] = o["M5_brand_presence"]
        return w

    @staticmethod
    def normalize_higher(value: float, min_val: float, max_val: float) -> float:
        if max_val == min_val:
            return 50.0
        return max(0.0, min(100.0, (value - min_val) / (max_val - min_val) * 100))

    def calculate_bounds(self, all_raw: Dict[str, RawMetrics]) -> Dict[str, Dict]:
        keys = ["M1_queries_count", "M2_snippets_count", "M5_brand_presence"]
        return {
            k: {"min": min(getattr(d, k) for d in all_raw.values()),
                "max": max(getattr(d, k) for d in all_raw.values())}
            for k in keys
        }

    def calculate_score(
        self, raw: RawMetrics, bounds: Dict[str, Dict], weights: Dict[str, float]
    ) -> Tuple[float, Dict[str, float], str]:
        key_map = {"M1_queries_count": "M1", "M2_snippets_count": "M2", "M5_brand_presence": "M5"}
        normalized = {}
        contributions = {}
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


class OutputGenerator:
    def __init__(self, results: List[CategoryResult]):
        self.results = results
        self.ts = datetime.now().strftime("%Y%m%d_%H%M%S")

    def save_json(self, filename: str = None) -> str:
        fn = filename or f"alice_output_{self.ts}.json"
        out = {
            "meta": {"generated_at": datetime.now().isoformat(), "source": "Yandex Search — вкладка Алиса"},
            "results": [
                {
                    "category_id": r.category_id,
                    "category_name": r.category_name,
                    "rank": r.rank,
                    "priority_score": r.priority_score,
                    "metrics": {"raw": r.metrics_raw, "normalized": r.metrics_normalized},
                    "key_driver": r.key_driver,
                    "brands_detected": r.brands_detected,
                    "data_quality_flag": r.data_quality_flag,
                    "top_brands_by_proximity": r.top_brands_by_proximity,
                    "pg_rank_in_top": r.pg_rank_in_top,
                }
                for r in self.results
            ],
        }
        with open(fn, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, indent=2)
        logger.info(f"✅ JSON saved: {fn}")
        return fn

    def save_xlsx(self, filename: str = None) -> str:
        fn = filename or f"alice_report_{self.ts}.xlsx"
        rows = [
            {
                "Rank": r.rank,
                "Category ID": r.category_id,
                "Category Name": r.category_name,
                "Priority Score": r.priority_score,
                "Key Driver": r.key_driver,
                "Quality Flag": r.data_quality_flag,
                "M1 Queries": r.metrics_raw.get("M1_queries_count"),
                "M2 Responses": r.metrics_raw.get("M2_snippets_count"),
                "M5 Brand Presence (%)": r.metrics_raw.get("M5_brand_presence"),
                "PG Brands": ", ".join(r.brands_detected.get("pg", [])),
                "Competitor Brands": ", ".join(r.brands_detected.get("competitors", [])),
                "Top Brands by Proximity": ", ".join(r.top_brands_by_proximity),
                "P&G Rank in Top": r.pg_rank_in_top,
            }
            for r in self.results
        ]
        pd.DataFrame(rows).sort_values("Rank").to_excel(fn, index=False)
        logger.info(f"✅ XLSX saved: {fn}")
        return fn

    def print_summary(self):
        logger.info("\n" + "=" * 65)
        logger.info("  ИТОГОВЫЙ РЕЙТИНГ КАТЕГОРИЙ P&G (ответы Алисы)")
        logger.info("=" * 65)
        for r in self.results:
            zone = "🟢 ЗЕЛЁНАЯ" if r.priority_score >= 80 else ("🟡 ЖЁЛТАЯ" if r.priority_score >= 50 else "🔴 КРАСНАЯ")
            pg = ", ".join(r.brands_detected.get("pg", [])) or "не обнаружены"
            comp = ", ".join(r.brands_detected.get("competitors", [])) or "—"
            top_str = ", ".join(r.top_brands_by_proximity[:8]) + ("..." if len(r.top_brands_by_proximity) > 8 else "")
            pg_rank_str = str(r.pg_rank_in_top) if r.pg_rank_in_top else "—"
            logger.info(
                f"  #{r.rank} {r.category_name:<15} Score: {r.priority_score:>6.2f}  {zone}\n"
                f"      Driver: {r.key_driver}  P&G: {pg}  Конкуренты: {comp}\n"
                f"      Топ по близости: {top_str or '—'}  |  P&G место: {pg_rank_str}"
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
    logger.info("  P&G ALICE PRIORITY ANALYZER — ETL PIPELINE")
    logger.info("  Источник: ответы нейросети Алиса (вкладка «Алиса» в Поиске)")
    if ALICE_CACHE:
        cache = _load_cache()
        logger.info(f"  Кеш: включён ({len(cache)} запросов)")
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

    # Единый кеш на весь запуск — загружается один раз, обновляется при новых ответах
    shared_cache: Dict[str, str] = _load_cache() if ALICE_CACHE else {}

    raw_store: Dict[str, RawMetrics] = {}
    quality_flags: Dict[str, str] = {}
    brands_store: Dict[str, Dict] = {}
    top_brands_store: Dict[str, List[str]] = {}
    pg_rank_store: Dict[str, Optional[int]] = {}
    cat_names = {"oral_care": "Oral Care", "baby_care": "Baby Care", "hair_care": "Hair Care"}

    for idx, (cat_id, queries) in enumerate(categories_queries.items()):
        if not queries:
            continue
        if QUICK_TEST:
            queries = queries[:2]
        cat_config = cfg.get_category(cat_id)
        cat_name = (cat_config.get("name") if cat_config else None) or cat_names.get(cat_id, cat_id)
        in_cache = sum(1 for q in queries if q.strip() in shared_cache and shared_cache.get(q.strip())) if shared_cache else 0
        logger.info(f"\n▶ [{cat_id}] {cat_name} — {len(queries)} запросов (в кеше: {in_cache})")
        try:
            metrics, flag, brands, top_brands, pg_rank = collector.collect_category_data(
                cat_id, queries, cache=shared_cache
            )
            raw_store[cat_id] = metrics
            quality_flags[cat_id] = flag
            brands_store[cat_id] = brands
            top_brands_store[cat_id] = top_brands
            pg_rank_store[cat_id] = pg_rank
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
                top_brands_by_proximity=top_brands_store.get(cat_id, []),
                pg_rank_in_top=pg_rank_store.get(cat_id),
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
