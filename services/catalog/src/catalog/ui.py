import time
from collections import deque
from datetime import datetime
from typing import Any

import httpx
from nicegui import ui

from catalog.config import settings


def _format_updated_at(raw_value: str | None) -> str:
    if not raw_value:
        return "—"
    try:
        dt = datetime.fromisoformat(raw_value.replace("Z", "+00:00"))
        return dt.astimezone().strftime("%H:%M:%S")
    except ValueError:
        return raw_value[:19]


class CatalogPriceTracker:
    def __init__(self, highlight_seconds: float = 8.0, history_limit: int = 10) -> None:
        self.highlight_seconds = highlight_seconds
        self._seen: dict[str, tuple[str, int]] = {}
        self._highlighted: dict[str, tuple[float, str]] = {}
        self.recent_changes: deque[dict[str, Any]] = deque(maxlen=history_limit)

    def update(
        self,
        products: list[dict[str, Any]],
        now: float | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        ts = time.monotonic() if now is None else now
        is_initial = not self._seen
        new_changes: list[dict[str, Any]] = []
        rows: list[dict[str, Any]] = []

        for product in products:
            pid = str(product["id"])
            price = str(product["price"])
            currency = str(product["currency"])
            version = int(product["priceVersion"])
            previous = self._seen.get(pid)

            if not is_initial and previous is not None and previous != (price, version):
                old_price, old_version = previous
                self._highlighted[pid] = (ts + self.highlight_seconds, old_price)
                change = {
                    "id": pid,
                    "name": str(product["name"]),
                    "oldPrice": old_price,
                    "newPrice": price,
                    "currency": currency,
                    "oldVersion": old_version,
                    "priceVersion": version,
                    "detectedAt": datetime.now().strftime("%H:%M:%S"),
                }
                self.recent_changes.appendleft(change)
                new_changes.append(change)

            self._seen[pid] = (price, version)

            highlight_entry = self._highlighted.get(pid)
            is_changed = highlight_entry is not None and ts < highlight_entry[0]
            if highlight_entry is not None and not is_changed:
                self._highlighted.pop(pid, None)

            change_label = (
                f"было {highlight_entry[1]} {currency}"
                if is_changed and highlight_entry is not None
                else "актуальна"
            )

            rows.append(
                {
                    "id": pid,
                    "name": str(product["name"]),
                    "price": f"{price} {currency}",
                    "priceVersion": f"v{version}",
                    "updatedAt": _format_updated_at(product.get("updatedAt")),
                    "changed": is_changed,
                    "statusText": change_label,
                }
            )

        return rows, new_changes


def register_pages() -> None:
    @ui.page("/")
    async def catalog_page() -> None:
        ui.page_title("Онлайн-каталог — Price Sync")
        tracker = CatalogPriceTracker(highlight_seconds=12.0)
        http_client = httpx.AsyncClient(base_url=settings.catalog_api_url, timeout=2.0)
        ui.context.client.on_disconnect(http_client.aclose)

        state: dict[str, Any] = {"auto_refresh": True, "busy": False}

        with ui.header().classes("items-center justify-between bg-slate-900 text-white px-6 py-3"):
            with ui.row().classes("items-center gap-3"):
                ui.icon("storefront", size="md")
                ui.label("Онлайн-каталог товаров (Price Sync)").classes("text-lg font-bold")
                api_badge = ui.badge("Подключение...", color="grey")
            with ui.row().classes("items-center gap-4"):
                last_sync_label = ui.label("Обновлено: —").classes("text-xs text-slate-300")
                ui.switch("Автообновление", value=True).bind_value(state, "auto_refresh")
                refresh_btn = ui.button("Обновить", icon="refresh").props("flat color=white")

        with ui.column().classes("w-full max-w-6xl mx-auto p-6 gap-5"):
            alert_card = ui.card().classes("w-full bg-red-50 border border-red-300")
            alert_card.set_visibility(False)
            with alert_card:
                with ui.row().classes("items-center gap-2 text-red-700 font-semibold"):
                    ui.icon("warning")
                    ui.label("Активные оповещения мониторинга")
                alert_list = ui.column().classes("gap-1 text-sm text-red-800")

            with ui.element("div").classes("w-full grid grid-cols-1 md:grid-cols-4 gap-4"):
                with ui.card().classes("p-4"):
                    ui.label("Обработано событий").classes("text-xs text-gray-500")
                    processed_val = ui.label("—").classes("text-2xl font-bold")
                    processed_sub = ui.label("applied: — | skipped: — | failed: —").classes(
                        "text-xs text-gray-500"
                    )
                with ui.card().classes("p-4"):
                    ui.label("Задержка обработки (DB)").classes("text-xs text-gray-500")
                    latency_val = ui.label("—").classes("text-2xl font-bold")
                    latency_sub = ui.label("avg: — | p95: — | max: —").classes(
                        "text-xs text-gray-500"
                    )
                    e2e_sub = ui.label("Сквозная до API: нет замеров").classes(
                        "text-xs text-blue-700 mt-1"
                    )
                with ui.card().classes("p-4"):
                    ui.label("Consumer Lag").classes("text-xs text-gray-500")
                    lag_val = ui.label("—").classes("text-2xl font-bold")
                    lag_sub = ui.label("group: —").classes("text-xs text-gray-500")
                    lag_hist_sub = ui.label("история: []").classes("text-xs text-gray-400")
                with ui.card().classes("p-4"):
                    ui.label("Пороги алертов (DB и API)").classes("text-xs text-gray-500")
                    threshold_val = ui.label("p99 > 200 мс").classes("text-lg font-bold")
                    threshold_sub = ui.label("lag > 50").classes("text-xs text-gray-500")

            with ui.card().classes("w-full p-4"):
                with ui.row().classes("w-full items-center justify-between mb-2"):
                    ui.label("Актуальные цены каталога").classes("text-base font-semibold")
                    ui.label(f"Источник API: {settings.catalog_api_url}").classes(
                        "text-xs text-gray-400"
                    )

                columns = [
                    {"name": "id", "label": "SKU", "field": "id", "align": "left"},
                    {"name": "name", "label": "Товар", "field": "name", "align": "left"},
                    {"name": "price", "label": "Цена", "field": "price", "align": "right"},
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
                    {
                        "name": "statusText",
                        "label": "Статус цены",
                        "field": "statusText",
                        "align": "center",
                    },
                ]
                table = ui.table(columns=columns, rows=[], row_key="id").classes("w-full")
                table.add_slot(
                    "body-cell-price",
                    """
                    <q-td :props="props">
                        <span :class="props.row.changed
                            ? 'px-2 py-1 rounded bg-emerald-100 text-emerald-900 font-bold'
                            : 'font-semibold'">
                            {{ props.value }}
                        </span>
                    </q-td>
                    """,
                )
                table.add_slot(
                    "body-cell-priceVersion",
                    """
                    <q-td :props="props">
                        <q-badge :color="props.row.changed ? 'positive' : 'primary'"
                                 :label="props.value" />
                    </q-td>
                    """,
                )
                table.add_slot(
                    "body-cell-statusText",
                    """
                    <q-td :props="props">
                        <q-badge :color="props.row.changed ? 'amber-8' : 'grey-6'"
                                 :label="props.value" />
                    </q-td>
                    """,
                )

            with ui.card().classes("w-full p-4"):
                ui.label("Лента последних изменений цен").classes("text-base font-semibold mb-2")
                history_box = ui.column().classes("gap-1 text-sm text-gray-700")
                with history_box:
                    ui.label("Пока новых обновлений в этой сессии не зафиксировано.").classes(
                        "text-gray-400 italic"
                    )

        async def refresh_data(force: bool = False) -> None:
            if state["busy"] or (not state["auto_refresh"] and not force):
                return
            state["busy"] = True
            try:
                prod_resp = await http_client.get("/products")
                mon_resp = await http_client.get("/monitoring", params={"record_lag": "false"})
                prod_resp.raise_for_status()
                mon_resp.raise_for_status()

                products = prod_resp.json()
                monitoring = mon_resp.json()

                api_badge.set_text("API онлайн")
                api_badge.props("color=positive")
                last_sync_label.set_text(f"Обновлено: {datetime.now().strftime('%H:%M:%S')}")

                rows, new_changes = tracker.update(products)
                table.rows = rows
                table.update()

                for change in new_changes:
                    ui.notify(
                        f"{change['name']}: {change['oldPrice']} → "
                        f"{change['newPrice']} {change['currency']} (v{change['priceVersion']})",
                        type="positive",
                        timeout=4000,
                    )

                if tracker.recent_changes:
                    history_box.clear()
                    with history_box:
                        for item in tracker.recent_changes:
                            ui.label(
                                f"[{item['detectedAt']}] {item['id']} ({item['name']}): "
                                f"{item['oldPrice']} → {item['newPrice']} {item['currency']} "
                                f"(v{item['oldVersion']} → v{item['priceVersion']})"
                            )

                processed_val.set_text(str(monitoring["processed"]))
                processed_sub.set_text(
                    f"applied: {monitoring['applied']} | "
                    f"skipped: {monitoring['skipped']} | "
                    f"failed: {monitoring['failed']}"
                )

                proc_latency = monitoring.get("processingLatency") or monitoring.get("latency")
                if proc_latency:
                    latency_val.set_text(f"p99: {proc_latency['p99Ms']} мс")
                    latency_sub.set_text(
                        f"avg: {proc_latency['avgMs']:.1f} мс | "
                        f"p95: {proc_latency['p95Ms']} мс | max: {proc_latency['maxMs']} мс"
                    )
                else:
                    latency_val.set_text("нет данных")
                    latency_sub.set_text("avg: — | p95: — | max: —")

                e2e = monitoring.get("endToEndLatency")
                if e2e:
                    e2e_sub.set_text(
                        f"Сквозная (API): p99 {e2e['p99Ms']} мс | "
                        f"avg {e2e['avgMs']:.1f} мс | p95 {e2e['p95Ms']} мс"
                    )
                else:
                    e2e_sub.set_text("Сквозная до API: нет замеров")

                lag = monitoring.get("consumerLag")
                if lag:
                    lag_val.set_text(str(lag["totalLag"]))
                    lag_sub.set_text(f"group: {lag['consumerGroup']}")
                else:
                    lag_val.set_text("н/д")
                    lag_sub.set_text("Kafka недоступна")

                lag_hist = monitoring.get("lagHistory", [])
                lag_hist_sub.set_text(f"история: {lag_hist[-5:]}")

                thresholds = monitoring.get("thresholds", {})
                threshold_val.set_text(f"p99 > {thresholds.get('p99LatencyMs', 200):.0f} мс")
                threshold_sub.set_text(
                    f"lag > {thresholds.get('consumerLagThreshold', 50)} "
                    f"(рост {thresholds.get('lagGrowthChecks', 2)}x)"
                )

                alerts = monitoring.get("alerts", [])
                alert_list.clear()
                if alerts:
                    alert_card.set_visibility(True)
                    with alert_list:
                        for alert in alerts:
                            ui.label(
                                f"• [{alert['severity'].upper()} / {alert['metric']}] "
                                f"{alert['message']}"
                            )
                else:
                    alert_card.set_visibility(False)
            except Exception as exc:
                api_badge.set_text("API недоступен")
                api_badge.props("color=negative")
                last_sync_label.set_text(f"Ошибка: {exc}")
            finally:
                state["busy"] = False

        refresh_btn.on_click(lambda: refresh_data(force=True))
        await refresh_data(force=True)
        ui.timer(settings.catalog_ui_refresh_seconds, refresh_data)


def main() -> None:
    register_pages()
    ui.run(
        host=settings.catalog_ui_host,
        port=settings.catalog_ui_port,
        title="Онлайн-каталог — Price Sync",
        reload=False,
        show=False,
    )


if __name__ in {"__main__", "__mp_main__"}:
    main()
