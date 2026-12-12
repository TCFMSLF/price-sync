#!/usr/bin/env python3
import argparse
import json
import math
import sys
import time
import uuid
from decimal import Decimal, InvalidOperation
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from urllib.parse import urlsplit

DEFAULT_ERP_URL = "http://127.0.0.1:8000"
DEFAULT_CATALOG_URL = "http://127.0.0.1:8001"
DEFAULT_PRODUCT = "SKU-001"
REQUEST_TIMEOUT_SECONDS = 10.0
MAX_PATCH_ATTEMPTS = 3
CATALOG_POLL_INTERVAL_SECONDS = 0.005

_CONNECTIONS: dict[tuple[str, str], HTTPConnection] = {}


class DemoError(RuntimeError):
    pass


class PriceUnchanged(DemoError):
    pass


def _decode_body(raw):
    text = raw.decode("utf-8", errors="replace")
    if not text.strip():
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def _short_body(body):
    if isinstance(body, str):
        return body[:300]
    return json.dumps(body, ensure_ascii=False)[:300]


def _get_connection(parsed):
    key = (parsed.scheme, parsed.netloc)
    conn = _CONNECTIONS.get(key)
    if conn is None:
        cls = HTTPSConnection if parsed.scheme == "https" else HTTPConnection
        conn = cls(parsed.hostname, parsed.port, timeout=REQUEST_TIMEOUT_SECONDS)
        _CONNECTIONS[key] = conn
    return conn


def _reset_connection(parsed):
    key = (parsed.scheme, parsed.netloc)
    conn = _CONNECTIONS.pop(key, None)
    if conn is not None:
        conn.close()


def request_json(method, url, payload=None):
    data = None
    headers = {"Accept": "application/json", "Connection": "keep-alive"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if method.upper() == "PATCH":
        headers["X-Correlation-ID"] = str(uuid.uuid4())

    parsed = urlsplit(url)
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    for attempt in range(2):
        conn = _get_connection(parsed)
        try:
            conn.request(method.upper(), path, body=data, headers=headers)
            response = conn.getresponse()
            raw = response.read()
            return response.status, _decode_body(raw)
        except (HTTPException, OSError, ValueError) as error:
            _reset_connection(parsed)
            if isinstance(error, TimeoutError) or attempt == 1:
                raise DemoError(f"Сервис недоступен: {url}: {error}") from error

    raise DemoError(f"Сервис недоступен: {url}")


def patch_price(erp_url, product_id, price, expected_version):
    url = f"{erp_url.rstrip('/')}/products/{product_id}/price"
    version = expected_version

    for _attempt in range(MAX_PATCH_ATTEMPTS):
        payload = {
            "newPrice": f"{price:.2f}",
            "expectedPriceVersion": version,
        }
        status, body = request_json("PATCH", url, payload)

        if 200 <= status < 300:
            if not isinstance(body, dict):
                raise DemoError("ERP вернул неожиданный ответ")
            return body

        detail = body.get("detail") if isinstance(body, dict) else None
        if status == 409 and isinstance(detail, dict):
            if "currentPriceVersion" not in detail:
                raise DemoError(f"ERP вернул конфликт без версии: {_short_body(body)}")
            try:
                version = int(detail["currentPriceVersion"])
            except (TypeError, ValueError) as error:
                raise DemoError(f"ERP вернул некорректную версию: {_short_body(body)}") from error
            continue
        if status == 409 and isinstance(detail, str):
            raise PriceUnchanged(detail)
        raise DemoError(f"ERP вернул HTTP {status}: {_short_body(body)}")

    raise DemoError("Не удалось изменить цену: конфликт версии не разрешён за 3 попытки")


def _validate_catalog_item(
    body,
    product_id,
    version,
    expected_price=None,
    expected_currency=None,
):
    actual_id = body.get("id")
    if actual_id != product_id:
        raise DemoError(f"Каталог вернул неверный SKU: ожидался {product_id}, получен {actual_id}")

    actual_currency = body.get("currency")
    if expected_currency is not None and actual_currency != expected_currency:
        raise DemoError(
            f"Каталог вернул неверную валюту для {product_id}: "
            f"ожидалась {expected_currency}, получена {actual_currency}"
        )

    try:
        current_version = int(body.get("priceVersion", 0))
    except (TypeError, ValueError) as error:
        raise DemoError(f"Каталог вернул некорректную версию: {_short_body(body)}") from error

    if expected_price is not None and current_version == version:
        try:
            actual_price = Decimal(str(body.get("price")))
            target_price = Decimal(str(expected_price))
        except (InvalidOperation, TypeError, ValueError) as error:
            raise DemoError(f"Каталог вернул некорректную цену: {_short_body(body)}") from error
        if actual_price != target_price:
            raise DemoError(
                f"Каталог обновил версию до {version}, но цена для {product_id} не совпала: "
                f"ожидалась {target_price:.2f}, получена {actual_price:.2f}"
            )


def wait_for_catalog(
    catalog_url,
    product_id,
    version,
    expected_price=None,
    expected_currency=None,
    timeout=10.0,
):
    url = f"{catalog_url.rstrip('/')}/products/{product_id}"
    deadline = time.monotonic() + timeout
    last_status = None
    last_body = None

    while True:
        status, body = request_json("GET", url)
        last_status = status
        last_body = body
        if status == 200 and isinstance(body, dict):
            try:
                current_version = int(body.get("priceVersion", 0))
            except (TypeError, ValueError):
                current_version = 0
            if current_version >= version:
                _validate_catalog_item(
                    body,
                    product_id,
                    version,
                    expected_price=expected_price,
                    expected_currency=expected_currency,
                )
                return body

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(CATALOG_POLL_INTERVAL_SECONDS, remaining))

    raise DemoError(
        f"Каталог не обновился до версии {version} за {timeout:.1f} с; "
        f"последний ответ HTTP {last_status}: {_short_body(last_body)}"
    )


def _report_e2e_samples(catalog_url, samples):
    if not samples:
        return
    try:
        request_json(
            "POST",
            f"{catalog_url.rstrip('/')}/monitoring/e2e-samples",
            {"latenciesMs": [round(float(value), 2) for value in samples]},
        )
    except DemoError:
        pass


def summarize_ms(values):
    if not values:
        return None
    ordered = sorted(values)
    p95_idx = max(0, math.ceil(0.95 * len(ordered)) - 1)
    p99_idx = max(0, math.ceil(0.99 * len(ordered)) - 1)
    return {
        "avgMs": sum(ordered) / len(ordered),
        "p95Ms": ordered[p95_idx],
        "p99Ms": ordered[p99_idx],
        "maxMs": ordered[-1],
        "sampleSize": len(ordered),
    }


def _parse_price(value, label):
    try:
        return Decimal(str(value))
    except InvalidOperation as error:
        raise DemoError(f"Некорректная {label}: {value}") from error


def _response_version(response):
    try:
        return int(response["priceVersion"])
    except (KeyError, TypeError, ValueError) as error:
        raise DemoError("ERP не вернул priceVersion") from error


def run_change(args):
    price = _parse_price(args.price, "цена")
    started = time.monotonic()

    response = patch_price(args.erp_url, args.product, price, args.expected_version)
    erp_committed = time.monotonic()
    version = _response_version(response)
    erp_commit_ms = (erp_committed - started) * 1000
    print("ERP: " + json.dumps(response, ensure_ascii=False))

    catalog = wait_for_catalog(
        args.catalog_url,
        args.product,
        version,
        expected_price=response.get("newPrice"),
        expected_currency=response.get("currency"),
    )
    catalog_ready = time.monotonic()
    api_e2e_ms = (catalog_ready - erp_committed) * 1000
    total_ms = (catalog_ready - started) * 1000
    _report_e2e_samples(args.catalog_url, [api_e2e_ms])
    print(
        f"Каталог: {json.dumps(catalog, ensure_ascii=False)}; "
        f"фиксация ERP={erp_commit_ms:.1f} мс, "
        f"ERP->CatalogAPI={api_e2e_ms:.1f} мс, итого={total_ms:.1f} мс"
    )


def run_measure(args):
    if args.count < 1:
        raise DemoError("Количество изменений должно быть больше нуля")

    price = _parse_price(args.start_price, "стартовая цена")
    expected_version = 1
    erp_commit_samples = []
    api_e2e_samples = []

    for index in range(args.count):
        applied_price = price
        t_start = time.monotonic()
        try:
            response = patch_price(
                args.erp_url,
                args.product,
                applied_price,
                expected_version,
            )
        except PriceUnchanged:
            applied_price = price + Decimal("0.01")
            t_start = time.monotonic()
            response = patch_price(
                args.erp_url,
                args.product,
                applied_price,
                expected_version,
            )

        t_erp_committed = time.monotonic()
        version = _response_version(response)
        wait_for_catalog(
            args.catalog_url,
            args.product,
            version,
            expected_price=response.get("newPrice"),
            expected_currency=response.get("currency"),
        )
        t_catalog_ready = time.monotonic()

        erp_ms = (t_erp_committed - t_start) * 1000
        api_ms = (t_catalog_ready - t_erp_committed) * 1000
        erp_commit_samples.append(erp_ms)
        api_e2e_samples.append(api_ms)

        expected_version = version
        price = applied_price + Decimal("1.00")
        print(
            f"{index + 1}/{args.count}: цена {applied_price:.2f}, версия {version} "
            f"(ERP={erp_ms:.1f} мс, ERP->API={api_ms:.1f} мс)"
        )

    erp_summary = summarize_ms(erp_commit_samples)
    api_summary = summarize_ms(api_e2e_samples)
    _report_e2e_samples(args.catalog_url, api_e2e_samples)

    status, body = request_json("GET", f"{args.catalog_url.rstrip('/')}/monitoring")
    if status == 404:
        status, body = request_json("GET", f"{args.catalog_url.rstrip('/')}/stats")
    if status != 200 or not isinstance(body, dict):
        raise DemoError(f"Каталог вернул статистику HTTP {status}: {_short_body(body)}")

    latency = body.get("processingLatency") or body.get("latency")
    if not isinstance(latency, dict):
        raise DemoError("В статистике нет данных о задержке")
    required = {"p95Ms", "p99Ms", "avgMs", "maxMs", "sampleSize"}
    if not required.issubset(latency):
        raise DemoError(f"В статистике нет полей задержки: {_short_body(latency)}")

    print(
        "ERP commit: avg={avgMs:.1f} мс, p95={p95Ms:.1f} мс, "
        "p99={p99Ms:.1f} мс, max={maxMs:.1f} мс, sampleSize={sampleSize}".format(**erp_summary)
    )
    print(
        "ERP -> Catalog API (E2E): avg={avgMs:.1f} мс, p95={p95Ms:.1f} мс, "
        "p99={p99Ms:.1f} мс, max={maxMs:.1f} мс, sampleSize={sampleSize}".format(**api_summary)
    )
    print(
        "Catalog DB (внутр. обработка occurredAt -> processed_at): "
        "avg={avgMs:.1f} мс, p95={p95Ms} мс, p99={p99Ms} мс, "
        "max={maxMs} мс, sampleSize={sampleSize}".format(**latency)
    )

    lag = body.get("consumerLag")
    if isinstance(lag, dict):
        print(f"Consumer Lag: total={lag.get('totalLag')} (group={lag.get('consumerGroup')})")
    alerts = body.get("alerts")
    if isinstance(alerts, list):
        print(f"Alerts ({len(alerts)}): {json.dumps(alerts, ensure_ascii=False)}")


def _add_common_arguments(parser):
    parser.add_argument("--erp-url", default=DEFAULT_ERP_URL, help="адрес ERP API")
    parser.add_argument("--catalog-url", default=DEFAULT_CATALOG_URL, help="адрес каталога")
    parser.add_argument("--product", default=DEFAULT_PRODUCT, help="идентификатор товара")


def build_parser():
    parser = argparse.ArgumentParser(description="Демонстрация синхронизации цен")
    subparsers = parser.add_subparsers(dest="command", required=True)

    change = subparsers.add_parser("change", help="изменить цену одного товара")
    _add_common_arguments(change)
    change.add_argument("--price", required=True, help="новая цена, например 1199.00")
    change.add_argument(
        "--expected-version",
        type=int,
        default=1,
        help="ожидаемая версия цены",
    )
    change.set_defaults(handler=run_change)

    measure = subparsers.add_parser("measure", help="измерить задержку синхронизации")
    _add_common_arguments(measure)
    measure.add_argument("--count", type=int, default=30, help="количество изменений")
    measure.add_argument("--start-price", default="900.00", help="стартовая цена")
    measure.set_defaults(handler=run_measure)

    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        args.handler(args)
    except DemoError as error:
        print(f"Ошибка: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
