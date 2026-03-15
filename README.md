# P&G Priority Analyzer — Стратегия продвижения в эпоху нейросетей

> Решение кейса **«Кто в ответе — тот в корзине: стратегия P&G в эпоху нейросетей»**  
> Cup IT 2026 | Changellenge >> × Procter & Gamble

--- 

## Команда CaseRiders

| Участник |
|----------|
| Буйкина Екатерина |
| Громов Сергей |
| Казанцев Александр |
| Ядрушкин Амаду |

---

## О кейсе

P&G предлагает разработать стратегию продвижения товаров с учётом влияния генеративного поиска. Пользователи всё чаще получают готовые ответы от нейросетей вместо списка ссылок — и именно эти ответы влияют на выбор товара.

**Задача:** проанализировать поисковые срезы и разработать стратегию продвижения товаров P&G в поисковых системах с генеративным поиском.

**Ограничения:** российский рынок, только отечественные поисковые системы с генеративным движком.

**Категории P&G:**
- **Oral Care** — Oral-B, Blend-a-Med (зубные щётки, пасты, ирригаторы)
- **Baby Care** — Pampers (подгузники)
- **Hair Care** — Head & Shoulders, Pantene, Herbal Essences, Old Spice (шампуни, бальзамы)

---

## Что было сделано

### 1. Три ETL-пайплайна для разных источников данных

Разработаны три независимых анализатора, каждый собирает данные из своего источника и формирует приоритизацию категорий P&G:

| Модуль | Источник данных | Метрики |
|--------|-----------------|---------|
| **Alice** | Ответы нейросети Алиса (вкладка «Алиса» в Поиске Яндекса) | M1, M2, M5 + топ брендов по близости упоминания |
| **Yandex** | Органическая выдача Yandex Search (ya.ru) | M1, M2, M5 (частота упоминаний в сниппетах) |
| **Ozon** | Маркетплейс Ozon + Yandex Wordstat | M1–M5 (объём поиска, насыщенность, рейтинг, цена, доля P&G) |

### 2. Алгоритм приоритизации

- **Метрики:** M1 (объём поиска), M2 (насыщенность выдачи), M3 (рейтинг), M4 (цена), M5 (доля брендов P&G)
- **Взвешенный скоринг:** нормализация метрик в диапазон 0–100, взвешенная сумма с настраиваемыми весами
- **Зоны приоритета:** 🟢 зелёная (≥80), 🟡 жёлтая (50–80), 🔴 красная (&lt;50)
- **Key driver:** определение главного фактора, влияющего на приоритет категории

### 3. Сбор данных

- **Alice:** Playwright + перехват API `neuralsearch/get_fresh_message`, клик по вкладке «Алиса», извлечение ответа
- **Yandex:** Playwright (с persistent context для обхода капчи) или requests, парсинг HTML/JSON
- **Ozon:** Playwright (обход 403), парсинг `__NEXT_DATA__`, widgetStates, BeautifulSoup; Wordstat reference для M1

### 4. Конфигурация и запросы

- **config.json** — категории, бренды P&G и конкуренты, веса метрик, `weight_override` по категориям
- **queries.txt** — поисковые запросы по категориям (брендовые, категорийные, сравнительные, консультационные)

### 5. Выходные данные

- **JSON** — полный отчёт с метриками, нормализованными значениями, обнаруженными брендами
- **XLSX** — сводная таблица для анализа и презентаций
- **Кеш** — сохранение ответов/сниппетов для повторных запусков без лишних запросов

### 6. Дополнительные возможности

- **Alice:** топ брендов по близости упоминания в тексте, место P&G в этом топе
- **Ozon:** валидационные тесты (bounds, config, ranking, brand matching)
- Переменные окружения для гибкой настройки (кеш, headless, Firefox, прокси, QUICK_TEST)

---

## Структура проекта

```
Cup-IT-2026-CaseRiders/
├── README.md
├── Кейс.pdf
├── Alice/
│   ├── alice_priority_analyzer.py   # Анализатор ответов Алисы
│   ├── config.json
│   ├── queries.txt
│   ├── requirements.txt
│   └── .env
├── Yandex/
│   ├── yandex_priority_analyzer.py  # Анализатор органической выдачи Яндекса
│   ├── config.json
│   ├── queries.txt
│   ├── requirements.txt
│   └── .env
└── Ozon/
    ├── ozon_priority_analyzer.py   # Анализатор маркетплейса Ozon
    ├── config.json
    ├── requirements.txt
    └── .env
```

---

## Установка и запуск

### Требования

- Python 3.9+
- Playwright (для Alice, Yandex, Ozon)

### Установка зависимостей

```bash
# Для каждого модуля (Alice, Yandex, Ozon):
cd Alice   # или Yandex, Ozon
pip install -r requirements.txt
playwright install chromium   # или firefox
```

### Запуск анализаторов

```bash
# Alice — ответы нейросети Алиса
cd Alice
python alice_priority_analyzer.py

# Yandex — органическая выдача
cd Yandex
python yandex_priority_analyzer.py

# Ozon — маркетплейс + Wordstat
cd Ozon
python ozon_priority_analyzer.py
```

### Переменные окружения

| Переменная | Описание |
|------------|----------|
| `QUICK_TEST=1` | Ограничить до 2 запросов на категорию (быстрая проверка) |
| `ALICE_CACHE=0` / `YANDEX_CACHE=0` | Отключить кеш |
| `ALICE_HEADED=1` / `YANDEX_HEADED=1` / `OZON_HEADED=1` | Запуск браузера в видимом режиме |
| `ALICE_FIREFOX=1` / `YANDEX_FIREFOX=1` / `OZON_FIREFOX=1` | Использовать Firefox вместо Chromium |
| `ALICE_USER_DATA=./browser_data` / `YANDEX_USER_DATA=./browser_data` | Persistent context (меньше капчи) |
| `HTTP_PROXY` / `HTTPS_PROXY` | Прокси для запросов |

---

## Результаты

После запуска в папке модуля создаются:

- `alice_output_YYYYMMDD_HHMMSS.json` / `yandex_output_*.json` / `output_*.json`
- `alice_report_*.xlsx` / `yandex_report_*.xlsx` / `report_*.xlsx`
- `alice_cache.json` / `yandex_cache.json` — кеш ответов
- `alice_responses.txt` (Alice) — сырые ответы Алисы

---

## Лицензия

Проект подготовлен в образовательных целях для Cup IT 2026.  
Кейс создан Changellenge >> по заказу Procter & Gamble.
