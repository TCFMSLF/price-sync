#!/usr/bin/env python3
"""CLI для регистрации и управления коннектором Debezium Outbox в Kafka Connect."""

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

DEFAULT_CONNECT_URL = "http://localhost:8083"
DEFAULT_CONFIG_PATH = Path("infra/debezium/erp-outbox-connector.json")
REQUEST_TIMEOUT_SECONDS = 10.0
POLL_INTERVAL_SECONDS = 0.5


class DebeziumError(RuntimeError):
    pass


def _decode_json(raw: bytes) -> Any:
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def request_json(method: str, url: str, payload: Any | None = None) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = Request(url, data=data, headers=headers, method=method.upper())
    try:
        with urlopen(req, timeout=REQUEST_TIMEOUT_SECONDS) as response:
            return response.status, _decode_json(response.read())
    except HTTPError as error:
        return error.code, _decode_json(error.read())
    except (URLError, OSError, ValueError) as error:
        raise DebeziumError(f"Kafka Connect недоступен ({url}): {error}") from error


def load_connector_definition(config_path: Path) -> tuple[str, dict[str, Any]]:
    raw = json.loads(config_path.read_text(encoding="utf-8"))
    name = raw.get("name")
    config = raw.get("config")
    if not isinstance(name, str) or not name.strip():
        raise DebeziumError(f"В конфиге {config_path} отсутствует имя коннектора")
    if not isinstance(config, dict) or not config:
        raise DebeziumError(f"В конфиге {config_path} отсутствует секция config")
    return name, config


def resolve_connector_name(args: argparse.Namespace) -> str:
    if getattr(args, "name", None):
        return args.name
    name, _ = load_connector_definition(Path(args.config))
    return name


def is_connector_running(status_body: Any) -> bool:
    if not isinstance(status_body, dict):
        return False
    connector = status_body.get("connector")
    tasks = status_body.get("tasks")
    if not isinstance(connector, dict) or connector.get("state") != "RUNNING":
        return False
    if not isinstance(tasks, list) or not tasks:
        return False
    return all(isinstance(task, dict) and task.get("state") == "RUNNING" for task in tasks)


def wait_for_connect_ready(connect_url: str, timeout: float) -> None:
    url = f"{connect_url.rstrip('/')}/connectors"
    deadline = time.monotonic() + timeout
    last_error: str | None = None

    while True:
        try:
            status, _ = request_json("GET", url)
            if status == 200:
                return
            last_error = f"HTTP {status}"
        except DebeziumError as error:
            last_error = str(error)

        if time.monotonic() >= deadline:
            raise DebeziumError(f"Kafka Connect не стал доступен за {timeout:.1f} с: {last_error}")
        time.sleep(POLL_INTERVAL_SECONDS)


def wait_for_running(connect_url: str, name: str, timeout: float) -> dict[str, Any]:
    url = f"{connect_url.rstrip('/')}/connectors/{name}/status"
    deadline = time.monotonic() + timeout
    last_body: Any = None

    while True:
        try:
            status, body = request_json("GET", url)
            last_body = body
            if status == 200 and is_connector_running(body):
                return body
        except DebeziumError as error:
            last_body = str(error)

        if time.monotonic() >= deadline:
            raise DebeziumError(
                f"Коннектор {name} не перешёл в RUNNING за {timeout:.1f} с: {last_body}"
            )
        time.sleep(POLL_INTERVAL_SECONDS)


def cmd_register(args: argparse.Namespace) -> int:
    name, config = load_connector_definition(Path(args.config))
    wait_for_connect_ready(args.connect_url, args.timeout)

    url = f"{args.connect_url.rstrip('/')}/connectors/{name}/config"
    status, body = request_json("PUT", url, config)
    if not (200 <= status < 300):
        raise DebeziumError(f"Не удалось зарегистрировать коннектор {name}: HTTP {status} {body}")

    running_status = wait_for_running(args.connect_url, name, args.timeout)
    print(json.dumps(running_status, ensure_ascii=False, indent=2))
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    name = resolve_connector_name(args)
    url = f"{args.connect_url.rstrip('/')}/connectors/{name}/status"
    status, body = request_json("GET", url)
    print(json.dumps(body, ensure_ascii=False, indent=2))
    if status != 200 or not is_connector_running(body):
        return 1
    return 0


def cmd_restart(args: argparse.Namespace) -> int:
    name = resolve_connector_name(args)
    url = f"{args.connect_url.rstrip('/')}/connectors/{name}/restart?includeTasks=true"
    status, body = request_json("POST", url)
    if status not in (200, 202, 204):
        raise DebeziumError(f"Не удалось перезапустить коннектор {name}: HTTP {status} {body}")

    running_status = wait_for_running(args.connect_url, name, args.timeout)
    print(json.dumps(running_status, ensure_ascii=False, indent=2))
    return 0


def cmd_delete(args: argparse.Namespace) -> int:
    name = resolve_connector_name(args)
    url = f"{args.connect_url.rstrip('/')}/connectors/{name}"
    status, body = request_json("DELETE", url)
    if status == 404:
        print(f"Коннектор {name} не найден (уже удалён)")
        return 0
    if not (200 <= status < 300):
        raise DebeziumError(f"Не удалось удалить коннектор {name}: HTTP {status} {body}")
    print(f"Коннектор {name} удалён")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Управление Debezium Outbox Connector")
    parser.add_argument(
        "--connect-url",
        default=DEFAULT_CONNECT_URL,
        help="адрес Kafka Connect REST API",
    )
    parser.add_argument(
        "--config",
        default=str(DEFAULT_CONFIG_PATH),
        help="путь к JSON-конфигурации коннектора",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    register_cmd = subparsers.add_parser("register", help="зарегистрировать или обновить коннектор")
    register_cmd.add_argument("--timeout", type=float, default=60.0, help="таймаут ожидания, сек")
    register_cmd.set_defaults(handler=cmd_register)

    status_cmd = subparsers.add_parser("status", help="показать статус коннектора")
    status_cmd.add_argument("--name", help="имя коннектора")
    status_cmd.set_defaults(handler=cmd_status)

    restart_cmd = subparsers.add_parser("restart", help="перезапустить коннектор и задачи")
    restart_cmd.add_argument("--name", help="имя коннектора")
    restart_cmd.add_argument("--timeout", type=float, default=60.0, help="таймаут ожидания, сек")
    restart_cmd.set_defaults(handler=cmd_restart)

    delete_cmd = subparsers.add_parser("delete", help="удалить коннектор")
    delete_cmd.add_argument("--name", help="имя коннектора")
    delete_cmd.set_defaults(handler=cmd_delete)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.handler(args)
    except DebeziumError as error:
        print(f"Ошибка: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
