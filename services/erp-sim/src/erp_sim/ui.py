from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import uuid4

import httpx
from nicegui import ui

from erp_sim.config import settings

MAX_PRICE = Decimal("9999999999.99")


def _format_ts(raw_value: str | None) -> str:
    if not raw_value:
        return "—"
    try:
        dt = datetime.fromisoformat(raw_value.replace("Z", "+00:00"))
        return dt.astimezone().strftime("%H:%M:%S")
    except ValueError:
        return raw_value[:19]


def normalize_price_input(raw_value: str) -> str:
    cleaned = raw_value.strip().replace(",", ".")
    if not cleaned:
        raise ValueError("Введите новую цену")
    try:
        value = Decimal(cleaned)
    except InvalidOperation as error:
        raise ValueError("Некорректный формат цены") from error

    if not value.is_finite():
        raise ValueError("Некорректный формат цены")
    if value < 0:
        raise ValueError("Цена не может быть отрицательной")
    if value > MAX_PRICE:
        raise ValueError("Цена превышает допустимый максимум")

    exponent = value.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -2:
        raise ValueError("Укажите цену не более чем с двумя знаками после запятой")

    return f"{value:.2f}"


def extract_api_error(status_code: int, body: Any) -> str:
    detail = body.get("detail") if isinstance(body, dict) else None
    if status_code == 409:
        if isinstance(detail, dict) and "currentPriceVersion" in detail:
            version = detail["currentPriceVersion"]
            return f"Конфликт версии: актуальная версия v{version}, данные обновлены"
        if isinstance(detail, str) and detail:
            return detail
        return "Конфликт обновления цены"
    if status_code == 404:
        return str(detail) if isinstance(detail, str) and detail else "Товар не найден"
    if status_code == 422:
        return "Некорректные данные цены или версии"
    if isinstance(detail, str) and detail:
        return f"Ошибка ERP API (HTTP {status_code}): {detail}"
    return f"Ошибка ERP API (HTTP {status_code})"


def format_product_rows(products: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for product in products:
        version = int(product["priceVersion"])
        price = str(product["price"])
        rows.append(
            {
                "id": str(product["id"]),
                "name": str(product["name"]),
                "price": price,
                "rawPrice": price,
                "currency": str(product["currency"]),
                "priceVersion": f"v{version}",
                "rawVersion": version,
                "updatedAt": _format_ts(product.get("updatedAt")),
            }
        )
    return rows


def format_outbox_rows(
    events: list[dict[str, Any]],
    publisher_mode: str = "python",
) -> list[dict[str, Any]]:
    is_debezium = publisher_mode.strip().lower() == "debezium"
    rows: list[dict[str, Any]] = []
    for event in events:
        event_id = str(event["id"])
        raw_payload = event.get("payload")
        inner = raw_payload.get("payload") if isinstance(raw_payload, dict) else None
        if isinstance(inner, dict):
            old_price = inner.get("oldPrice", "?")
            new_price = inner.get("newPrice", "?")
            currency = inner.get("currency", "")
            price_change = f"{old_price} → {new_price} {currency}".strip()
            version_text = f"v{inner['priceVersion']}" if "priceVersion" in inner else "—"
        else:
            price_change = "—"
            version_text = "—"

        status = str(event.get("status", "pending"))
        if status == "published":
            status_label, status_color = "Опубликовано", "positive"
        elif status == "error":
            status_label, status_color = "Ошибка", "negative"
        elif is_debezium:
            status_label, status_color = "WAL / CDC", "info"
        else:
            status_label, status_color = "Ожидает", "warning"

        last_error = event.get("lastError")
        rows.append(
            {
                "idShort": event_id[:8],
                "eventId": event_id,
                "aggregateId": str(event.get("aggregateId", "—")),
                "priceChange": price_change,
                "priceVersion": version_text,
                "createdAt": _format_ts(event.get("createdAt")),
                "publishedAt": _format_ts(event.get("publishedAt")),
                "status": status,
                "statusLabel": status_label,
                "statusColor": status_color,
                "attempts": int(event.get("attempts", 0)),
                "lastError": str(last_error)[:120] if last_error else "—",
            }
        )
    return rows


def register_pages() -> None:
    @ui.page("/")
    async def erp_page() -> None:
        ui.page_title("ERP — Управление ценами (Price Sync)")
        http_client = httpx.AsyncClient(base_url=settings.erp_api_url, timeout=3.0)
        ui.context.client.on_disconnect(http_client.aclose)

        state: dict[str, Any] = {
            "auto_refresh": True,
            "busy": False,
            "products_by_id": {},
        }
        mode = settings.publisher_mode.strip().lower()
        mode_color = "info" if mode == "debezium" else "primary"

        with ui.header().classes("items-center justify-between bg-slate-900 text-white px-6 py-3"):
            with ui.row().classes("items-center gap-3"):
                ui.icon("inventory_2", size="md")
                ui.label("ERP — Управление ценами (Price Sync)").classes("text-lg font-bold")
                api_badge = ui.badge("Подключение...", color="grey")
                ui.badge(f"Публикация: {settings.publisher_mode}", color=mode_color)
            with ui.row().classes("items-center gap-4"):
                last_sync_label = ui.label("Обновлено: —").classes("text-xs text-slate-300")
                ui.switch("Автообновление", value=True).bind_value(state, "auto_refresh")
                refresh_btn = ui.button("Обновить", icon="refresh").props("flat color=white")

        with ui.column().classes("w-full max-w-6xl mx-auto p-6 gap-5"):
            with ui.card().classes("w-full p-4"):
                ui.label("Изменение цены товара").classes("text-base font-semibold mb-3")
                with ui.row().classes("w-full items-end gap-4 flex-wrap"):
                    sku_select = ui.select(
                        options={},
                        label="Товар (SKU)",
                    ).classes("min-w-64")
                    current_info_label = ui.label("Текущая цена: — | Версия: —").classes(
                        "text-sm text-gray-600 pb-2"
                    )
                    price_input = ui.input(
                        label="Новая цена",
                        placeholder="Например, 1499.00",
                    ).classes("w-48")
                    save_btn = ui.button("Сохранить цену", icon="save", color="primary")

            with ui.card().classes("w-full p-4"):
                with ui.row().classes("w-full items-center justify-between mb-2"):
                    ui.label("Товары ERP").classes("text-base font-semibold")
                    ui.label(f"Источник API: {settings.erp_api_url}").classes(
                        "text-xs text-gray-400"
                    )
                product_columns = [
                    {"name": "id", "label": "SKU", "field": "id", "align": "left"},
                    {"name": "name", "label": "Товар", "field": "name", "align": "left"},
                    {"name": "price", "label": "Цена", "field": "price", "align": "right"},
                    {"name": "currency", "label": "Валюта", "field": "currency", "align": "center"},
                    {
                        "name": "priceVersion",
                        "label": "Версия",
                        "field": "priceVersion",
                        "align": "center",
                    },
                    {
                        "name": "updatedAt",
                        "label": "Обновлено",
                        "field": "updatedAt",
                        "align": "center",
                    },
                ]
                products_table = ui.table(
                    columns=product_columns,
                    rows=[],
                    row_key="id",
                ).classes("w-full cursor-pointer")
                products_table.add_slot(
                    "body-cell-priceVersion",
                    """
                    <q-td :props="props">
                        <q-badge color="primary" :label="props.value" />
                    </q-td>
                    """,
                )

            with ui.card().classes("w-full p-4"):
                ui.label("Последние события Outbox").classes("text-base font-semibold mb-2")
                outbox_columns = [
                    {
                        "name": "createdAt",
                        "label": "Создано",
                        "field": "createdAt",
                        "align": "left",
                    },
                    {
                        "name": "aggregateId",
                        "label": "SKU",
                        "field": "aggregateId",
                        "align": "left",
                    },
                    {
                        "name": "priceChange",
                        "label": "Изменение",
                        "field": "priceChange",
                        "align": "left",
                    },
                    {
                        "name": "priceVersion",
                        "label": "Версия",
                        "field": "priceVersion",
                        "align": "center",
                    },
                    {"name": "idShort", "label": "Event ID", "field": "idShort", "align": "left"},
                    {
                        "name": "statusLabel",
                        "label": "Статус",
                        "field": "statusLabel",
                        "align": "center",
                    },
                    {
                        "name": "attempts",
                        "label": "Попытки",
                        "field": "attempts",
                        "align": "center",
                    },
                    {"name": "lastError", "label": "Ошибка", "field": "lastError", "align": "left"},
                ]
                outbox_table = ui.table(
                    columns=outbox_columns,
                    rows=[],
                    row_key="eventId",
                ).classes("w-full")
                outbox_table.add_slot(
                    "body-cell-statusLabel",
                    """
                    <q-td :props="props">
                        <q-badge :color="props.row.statusColor" :label="props.value" />
                    </q-td>
                    """,
                )

        def update_selected_summary() -> None:
            sku = sku_select.value
            product = state["products_by_id"].get(sku) if sku else None
            if product is None:
                current_info_label.set_text("Текущая цена: — | Версия: —")
                return
            current_info_label.set_text(
                f"Текущая цена: {product['price']} {product['currency']} "
                f"| Версия: v{product['priceVersion']}"
            )

        def on_product_row_click(event: Any) -> None:
            args = event.args
            row = args[1] if isinstance(args, list) and len(args) >= 2 else None
            if isinstance(row, dict) and "id" in row:
                sku_select.value = row["id"]
                sku_select.update()
                update_selected_summary()

        sku_select.on_value_change(lambda _: update_selected_summary())
        products_table.on("rowClick", on_product_row_click)

        async def refresh_data(force: bool = False) -> None:
            if state["busy"] or (not state["auto_refresh"] and not force):
                return
            state["busy"] = True
            try:
                prod_resp = await http_client.get("/products")
                outbox_resp = await http_client.get("/outbox", params={"limit": 20})
                prod_resp.raise_for_status()
                outbox_resp.raise_for_status()

                products = prod_resp.json()
                events = outbox_resp.json()

                api_badge.set_text("API онлайн")
                api_badge.props("color=positive")
                last_sync_label.set_text(f"Обновлено: {datetime.now().strftime('%H:%M:%S')}")

                state["products_by_id"] = {str(p["id"]): p for p in products}
                options = {str(p["id"]): f"{p['id']} — {p['name']}" for p in products}
                if sku_select.options != options:
                    selected = (
                        sku_select.value
                        if sku_select.value in options
                        else next(iter(options), None)
                    )
                    sku_select.set_options(options, value=selected)
                elif options and sku_select.value not in options:
                    sku_select.value = next(iter(options))
                update_selected_summary()

                products_table.rows = format_product_rows(products)
                products_table.update()

                outbox_table.rows = format_outbox_rows(
                    events,
                    publisher_mode=settings.publisher_mode,
                )
                outbox_table.update()
            except Exception as exc:
                api_badge.set_text("API недоступен")
                api_badge.props("color=negative")
                last_sync_label.set_text(f"Ошибка: {exc}")
            finally:
                state["busy"] = False

        async def submit_price_change() -> None:
            sku = sku_select.value
            product = state["products_by_id"].get(sku) if sku else None
            if product is None:
                ui.notify("Выберите товар из списка", type="warning")
                return

            try:
                new_price = normalize_price_input(price_input.value or "")
            except ValueError as error:
                ui.notify(str(error), type="warning")
                return

            payload = {
                "newPrice": new_price,
                "expectedPriceVersion": int(product["priceVersion"]),
            }
            save_btn.disable()
            try:
                response = await http_client.patch(
                    f"/products/{sku}/price",
                    json=payload,
                    headers={"X-Correlation-ID": str(uuid4())},
                )
            except Exception as exc:
                ui.notify(f"ERP API недоступен: {exc}", type="negative")
                return
            finally:
                save_btn.enable()

            try:
                body = response.json()
            except ValueError:
                body = None

            if 200 <= response.status_code < 300 and isinstance(body, dict):
                ui.notify(
                    f"{sku}: {body['oldPrice']} → {body['newPrice']} "
                    f"{body['currency']} (v{body['priceVersion']})",
                    type="positive",
                    timeout=4000,
                )
                price_input.value = ""
            else:
                ui.notify(
                    extract_api_error(response.status_code, body),
                    type="negative",
                    timeout=5000,
                )

            await refresh_data(force=True)

        save_btn.on_click(submit_price_change)
        refresh_btn.on_click(lambda: refresh_data(force=True))
        await refresh_data(force=True)
        ui.timer(settings.erp_ui_refresh_seconds, refresh_data)


def main() -> None:
    register_pages()
    ui.run(
        host=settings.erp_ui_host,
        port=settings.erp_ui_port,
        title="ERP — Управление ценами (Price Sync)",
        reload=False,
        show=False,
    )


if __name__ in {"__main__", "__mp_main__"}:
    main()
