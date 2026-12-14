"""Настраивает Metabase через REST API: администратор, подключение к PostgreSQL, 6 дашбордов.

Делает то же, что можно сделать руками в UI (см. README). Идемпотентно: существующие
вопросы и дашборды обновляются, а не создаются заново.

Каждый вопрос — SQL-запрос к view из postgres/init/02_reports.sql.

Переменные окружения:
  METABASE_URL, METABASE_EMAIL, METABASE_PASSWORD, PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request

URL = os.environ["METABASE_URL"]
EMAIL = os.environ["METABASE_EMAIL"]
PASSWORD = os.environ["METABASE_PASSWORD"]

DATABASE_NAME = "Petshop (PostgreSQL)"
COLLECTION_NAME = "Лабораторная №5"
COLOR = "#509EE3"
GRID_WIDTH = 24

session = ""


def call(method: str, path: str, payload=None):
    headers = {"Content-Type": "application/json"}
    if session:
        headers["X-Metabase-Session"] = session
    request = urllib.request.Request(
        URL + path, method=method, headers=headers,
        data=json.dumps(payload).encode() if payload is not None else None)
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return json.loads(response.read() or b"null")
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"{method} {path}: HTTP {exc.code}: {exc.read().decode(errors='replace')[:1000]}") from exc


# ---------------------------------------------------------------------------
# Описание дашбордов
# ---------------------------------------------------------------------------

def card(name: str, sql: str, display: str, width: int = 12, height: int = 7, **settings) -> dict:
    return {"name": name, "sql": sql, "display": display, "width": width, "height": height,
            "settings": settings}


def chart(name: str, sql: str, display: str, dimension: str, metric: str, title: str,
          width: int = 12, height: int = 7, axis_title: str = "", **settings) -> dict:
    """Диаграмма с одной серией: одна ось значений и один цвет."""
    return card(name, sql, display, width, height, **{
        "graph.dimensions": [dimension],
        "graph.metrics": [metric],
        "graph.x_axis.title_text": axis_title,
        "graph.y_axis.title_text": title,
        "series_settings": {metric: {"title": title, "color": COLOR}},
        **settings})


def table(name: str, sql: str, titles: dict[str, str], width: int = 12, height: int = 8) -> dict:
    return card(name, sql, "table", width, height, column_settings={
        json.dumps(["name", column], separators=(",", ":")): {"column_title": title}
        for column, title in titles.items()})


MONTHS = {"graph.x_axis.scale": "ordinal"}
LABELS = {"graph.show_values": True}

DASHBOARDS = [
    ("1. Продажи по продуктам", "Выручка, количество продаж и популярность продуктов", [
        chart("Топ-10 самых продаваемых продуктов",
              "SELECT product, total_quantity FROM report_product_top10 ORDER BY rank",
              "row", "product", "total_quantity", "Продано, шт.", height=9, **LABELS),
        chart("Выручка по категориям продуктов",
              "SELECT product_category, revenue FROM report_product_revenue_by_category ORDER BY revenue DESC",
              "bar", "product_category", "revenue", "Выручка", height=9, **LABELS),
        table("Средний рейтинг и количество отзывов по продуктам",
              "SELECT product_name, product_category, product_brand, avg_rating, reviews_count, orders_count\n"
              "FROM report_product_ratings ORDER BY product",
              {"product_name": "Продукт", "product_category": "Категория", "product_brand": "Бренд",
               "avg_rating": "Средний рейтинг", "reviews_count": "Отзывов", "orders_count": "Продаж"},
              width=24),
    ]),
    ("2. Продажи по клиентам", "Покупательское поведение и сегментация клиентов", [
        chart("Топ-10 клиентов по сумме покупок",
              "SELECT customer, total_spent FROM report_customer_top10 ORDER BY rank",
              "row", "customer", "total_spent", "Сумма покупок", height=9, **LABELS),
        chart("Распределение клиентов по странам (топ-15)",
              "SELECT customer_country, customers_count FROM report_customer_by_country\n"
              "ORDER BY customers_count DESC, customer_country LIMIT 15",
              "row", "customer_country", "customers_count", "Клиентов", height=9, **LABELS),
        table("Распределение клиентов по всем странам",
              "SELECT customer_country, customers_count, customers_share_pct, revenue\n"
              "FROM report_customer_by_country ORDER BY customers_count DESC, customer_country",
              {"customer_country": "Страна", "customers_count": "Клиентов",
               "customers_share_pct": "Доля, %", "revenue": "Выручка"}),
        table("Средний чек каждого клиента",
              "SELECT customer, customer_email, customer_country, orders_count, total_spent, avg_check\n"
              "FROM report_customer_avg_check ORDER BY avg_check DESC, customer_email",
              {"customer": "Клиент", "customer_email": "Email", "customer_country": "Страна",
               "orders_count": "Заказов", "total_spent": "Сумма", "avg_check": "Средний чек"}),
    ]),
    ("3. Продажи по времени", "Сезонность и тренды продаж", [
        chart("Месячный тренд выручки",
              "SELECT to_char(month, 'YYYY-MM') AS month, revenue FROM report_time_monthly ORDER BY 1",
              "line", "month", "revenue", "Выручка", **MONTHS),
        chart("Количество заказов по месяцам",
              "SELECT to_char(month, 'YYYY-MM') AS month, orders_count FROM report_time_monthly ORDER BY 1",
              "bar", "month", "orders_count", "Заказов", **MONTHS),
        table("Годовой тренд продаж",
              "SELECT year::text AS year, orders_count, total_quantity, revenue, avg_order_value\n"
              "FROM report_time_yearly ORDER BY year",
              {"year": "Год", "orders_count": "Заказов", "total_quantity": "Продано, шт.",
               "revenue": "Выручка", "avg_order_value": "Средний заказ"}, height=3, width=24),
        chart("Изменение выручки к предыдущему месяцу, %",
              "SELECT period, change_pct FROM report_time_period_comparison\n"
              "WHERE period_type = 'month' AND change_pct IS NOT NULL ORDER BY period",
              "bar", "period", "change_pct", "Изменение, %", **MONTHS, **LABELS),
        chart("Выручка по кварталам",
              "SELECT period, revenue FROM report_time_period_comparison\n"
              "WHERE period_type = 'quarter' ORDER BY period",
              "bar", "period", "revenue", "Выручка", **MONTHS, **LABELS),
        table("Сравнение выручки за периоды (месяц, квартал, год)",
              "SELECT CASE period_type WHEN 'month' THEN 'месяц' WHEN 'quarter' THEN 'квартал' ELSE 'год' END AS type,\n"
              "       period, revenue, prev_revenue, change_abs, change_pct\n"
              "FROM report_time_period_comparison ORDER BY period_type, period_start",
              {"type": "Тип", "period": "Период", "revenue": "Выручка", "prev_revenue": "Пред. период",
               "change_abs": "Изменение", "change_pct": "Изменение, %"}),
        chart("Средний размер заказа по месяцам",
              "SELECT to_char(month, 'YYYY-MM') AS month, avg_order_value FROM report_time_avg_order_by_month ORDER BY 1",
              "line", "month", "avg_order_value", "Средний заказ", height=8, **MONTHS, **LABELS),
    ]),
    ("4. Продажи по магазинам", "Эффективность магазинов", [
        chart("Топ-5 магазинов по выручке",
              "SELECT store_name, revenue FROM report_store_top5 ORDER BY rank",
              "row", "store_name", "revenue", "Выручка", height=9, **LABELS),
        chart("Выручка по странам магазинов (топ-15)",
              "SELECT store_country, revenue FROM report_store_by_country ORDER BY revenue DESC LIMIT 15",
              "row", "store_country", "revenue", "Выручка", height=9, **LABELS),
        chart("Выручка по городам (топ-15)",
              "SELECT store_city || ', ' || store_country AS city, revenue FROM report_store_by_city\n"
              "ORDER BY revenue DESC LIMIT 15",
              "row", "city", "revenue", "Выручка", height=9, **LABELS),
        table("Средний чек каждого магазина",
              "SELECT store_name, orders_count, revenue, avg_check FROM report_store_avg_check\n"
              "ORDER BY avg_check DESC, store_name",
              {"store_name": "Магазин", "orders_count": "Заказов", "revenue": "Выручка",
               "avg_check": "Средний чек"}, height=9),
        table("Продажи по всем городам и странам",
              "SELECT store_country, store_city, orders_count, total_quantity, revenue FROM report_store_by_city\n"
              "ORDER BY revenue DESC, store_country, store_city",
              {"store_country": "Страна", "store_city": "Город", "orders_count": "Заказов",
               "total_quantity": "Продано, шт.", "revenue": "Выручка"}, width=24),
    ]),
    ("5. Продажи по поставщикам", "Эффективность поставщиков", [
        chart("Топ-5 поставщиков по выручке",
              "SELECT supplier_name, revenue FROM report_supplier_top5 ORDER BY rank",
              "row", "supplier_name", "revenue", "Выручка", height=9, **LABELS),
        chart("Выручка по странам поставщиков (топ-15)",
              "SELECT supplier_country, revenue FROM report_supplier_by_country ORDER BY revenue DESC LIMIT 15",
              "row", "supplier_country", "revenue", "Выручка", height=9, **LABELS),
        table("Средняя цена товаров каждого поставщика",
              "SELECT supplier_name, products_count, avg_product_price, min_product_price, max_product_price\n"
              "FROM report_supplier_avg_price ORDER BY avg_product_price DESC, supplier_name",
              {"supplier_name": "Поставщик", "products_count": "Товаров", "avg_product_price": "Средняя цена",
               "min_product_price": "Мин. цена", "max_product_price": "Макс. цена"}),
        table("Продажи по всем странам поставщиков",
              "SELECT supplier_country, orders_count, total_quantity, revenue, revenue_share_pct\n"
              "FROM report_supplier_by_country ORDER BY revenue DESC, supplier_country",
              {"supplier_country": "Страна", "orders_count": "Заказов", "total_quantity": "Продано, шт.",
               "revenue": "Выручка", "revenue_share_pct": "Доля выручки, %"}),
    ]),
    ("6. Качество продукции", "Отзывы и рейтинги товаров", [
        table("Продукты с наивысшим рейтингом",
              "SELECT rank, product, avg_rating, reviews_count, orders_count FROM report_quality_best_rated ORDER BY rank",
              {"rank": "№", "product": "Продукт", "avg_rating": "Рейтинг", "reviews_count": "Отзывов",
               "orders_count": "Продаж"}),
        table("Продукты с наименьшим рейтингом",
              "SELECT rank, product, avg_rating, reviews_count, orders_count FROM report_quality_worst_rated ORDER BY rank",
              {"rank": "№", "product": "Продукт", "avg_rating": "Рейтинг", "reviews_count": "Отзывов",
               "orders_count": "Продаж"}),
        chart("Среднее количество в заказе по рейтингу товара",
              "SELECT product_rating, avg_quantity FROM report_quality_sales_by_rating ORDER BY product_rating",
              "scatter", "product_rating", "avg_quantity", "Среднее количество в заказе",
              axis_title="Рейтинг товара", **{"graph.y_axis.auto_range": True, "graph.x_axis.scale": "linear"}),
        table("Корреляция рейтинга и объёма продаж (Пирсон)",
              "SELECT metric, correlation, points FROM report_quality_rating_sales_correlation ORDER BY metric",
              {"metric": "Пара показателей", "correlation": "Корреляция", "points": "Точек"}, height=7),
        chart("Продукты с наибольшим количеством отзывов",
              "SELECT product, reviews_count FROM report_quality_most_reviewed ORDER BY rank",
              "row", "product", "reviews_count", "Отзывов", width=24, height=9, **LABELS),
    ]),
]


# ---------------------------------------------------------------------------
# Настройка Metabase
# ---------------------------------------------------------------------------

def authorize() -> None:
    global session
    properties = call("GET", "/api/session/properties")
    if properties.get("has-user-setup"):
        session = call("POST", "/api/session", {"username": EMAIL, "password": PASSWORD})["id"]
        print(f"logged in as {EMAIL}")
        return
    session = call("POST", "/api/setup", {
        "token": properties["setup-token"],
        "user": {"first_name": "Admin", "last_name": "Lab", "email": EMAIL,
                 "password": PASSWORD, "password_confirm": PASSWORD, "site_name": "BigDataNiFi"},
        "prefs": {"site_name": "BigDataNiFi", "site_locale": "ru", "allow_tracking": False},
    })["id"]
    print(f"administrator {EMAIL} created")


def ensure_database() -> int:
    existing = call("GET", "/api/database")
    existing = existing["data"] if isinstance(existing, dict) else existing
    for db in existing:
        if db["name"] == DATABASE_NAME:
            return db["id"]
    created = call("POST", "/api/database", {
        "name": DATABASE_NAME, "engine": "postgres", "is_full_sync": True,
        "details": {"host": os.environ["PG_HOST"], "port": int(os.environ["PG_PORT"]),
                    "dbname": os.environ["PG_DB"], "user": os.environ["PG_USER"],
                    "password": os.environ["PG_PASSWORD"], "ssl": False,
                    "schema-filters-type": "inclusion", "schema-filters-patterns": "public"}})
    print(f"database '{DATABASE_NAME}' connected")
    return created["id"]


def ensure_collection() -> int:
    for collection in call("GET", "/api/collection"):
        if collection["name"] == COLLECTION_NAME and not collection.get("archived"):
            return collection["id"]
    return call("POST", "/api/collection", {"name": COLLECTION_NAME})["id"]


def collection_items(collection_id: int, model: str) -> dict[str, int]:
    items = call("GET", f"/api/collection/{collection_id}/items?models={model}&limit=1000")["data"]
    return {item["name"]: item["id"] for item in items}


def ensure_card(spec: dict, existing: dict[str, int], database_id: int, collection_id: int) -> int:
    payload = {
        "name": spec["name"], "type": "question", "display": spec["display"],
        "collection_id": collection_id, "visualization_settings": spec["settings"],
        "dataset_query": {"type": "native", "database": database_id, "native": {"query": spec["sql"]}},
    }
    if spec["name"] in existing:
        call("PUT", f"/api/card/{existing[spec['name']]}", payload)
        return existing[spec["name"]]
    return call("POST", "/api/card", payload)["id"]


def layout(cards: list[dict]) -> list[tuple[int, int]]:
    """Раскладывает карточки слева направо по сетке в 24 колонки; строка — по высоте самой высокой."""
    positions, row, col, row_height = [], 0, 0, 0
    for spec in cards:
        if col + spec["width"] > GRID_WIDTH:
            row, col, row_height = row + row_height, 0, 0
        positions.append((row, col))
        col += spec["width"]
        row_height = max(row_height, spec["height"])
    return positions


def ensure_dashboard(name: str, description: str, specs: list[dict], card_ids: list[int],
                     existing: dict[str, int], collection_id: int) -> int:
    dashboard_id = existing.get(name)
    if dashboard_id is None:
        dashboard_id = call("POST", "/api/dashboard", {
            "name": name, "description": description, "collection_id": collection_id})["id"]
    placed = {d["card_id"]: d["id"] for d in call("GET", f"/api/dashboard/{dashboard_id}")["dashcards"]}
    dashcards = []
    for number, (spec, card_id, (row, col)) in enumerate(zip(specs, card_ids, layout(specs)), 1):
        dashcards.append({
            "id": placed.get(card_id, -number), "card_id": card_id, "row": row, "col": col,
            "size_x": spec["width"], "size_y": spec["height"],
            "parameter_mappings": [], "visualization_settings": {}})
    call("PUT", f"/api/dashboard/{dashboard_id}", {
        "name": name, "description": description, "width": "full", "dashcards": dashcards})
    return dashboard_id


def check_card(name: str, card_id: int) -> bool:
    """Выполняет запрос карточки: ошибка в SQL должна быть видна сразу, а не при открытии дашборда."""
    result = call("POST", f"/api/card/{card_id}/query", {})
    if result.get("status") != "completed":
        print(f"  FAILED {name}: {result.get('error')}")
        return False
    return True


def main() -> int:
    for attempt in range(60):
        try:
            authorize()
            break
        except (RuntimeError, OSError) as exc:
            print(f"Metabase is not ready yet (attempt {attempt + 1}): {exc}")
            time.sleep(3)
    else:
        raise SystemExit("Metabase is not available")

    database_id = ensure_database()
    call("POST", f"/api/database/{database_id}/sync_schema")
    collection_id = ensure_collection()
    existing_cards = collection_items(collection_id, "card")
    existing_dashboards = collection_items(collection_id, "dashboard")

    failed = 0
    for name, description, specs in DASHBOARDS:
        card_ids = [ensure_card(s, existing_cards, database_id, collection_id) for s in specs]
        failed += sum(not check_card(s["name"], i) for s, i in zip(specs, card_ids))
        dashboard_id = ensure_dashboard(name, description, specs, card_ids, existing_dashboards, collection_id)
        print(f"dashboard '{name}': {len(specs)} cards, /dashboard/{dashboard_id}")
    print("all cards are executable" if not failed else f"{failed} card(s) failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
