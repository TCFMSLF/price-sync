import importlib.util
import json
from pathlib import Path


def _load_debezium_cli():
    script_path = Path(__file__).resolve().parents[3] / "scripts" / "debezium.py"
    spec = importlib.util.spec_from_file_location("debezium_cli", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_connector_config_matches_outbox_contract():
    config_path = (
        Path(__file__).resolve().parents[3] / "infra" / "debezium" / "erp-outbox-connector.json"
    )
    data = json.loads(config_path.read_text(encoding="utf-8"))

    assert data["name"] == "erp-outbox-connector"
    cfg = data["config"]
    assert cfg["connector.class"] == "io.debezium.connector.postgresql.PostgresConnector"
    assert cfg["database.dbname"] == "erp"
    assert cfg["table.include.list"] == "public.outbox"
    assert cfg["plugin.name"] == "pgoutput"
    assert cfg["skipped.operations"] == "u,d,t"
    assert cfg["key.converter"] == "org.apache.kafka.connect.storage.StringConverter"
    assert cfg["value.converter"] == "org.apache.kafka.connect.storage.StringConverter"
    assert cfg["transforms"] == "outbox"
    assert cfg["transforms.outbox.type"] == "io.debezium.transforms.outbox.EventRouter"
    assert cfg["transforms.outbox.table.field.event.id"] == "id"
    assert cfg["transforms.outbox.table.field.event.key"] == "aggregateid"
    assert cfg["transforms.outbox.table.field.event.type"] == "type"
    assert cfg["transforms.outbox.table.field.event.payload"] == "payload"
    assert cfg["transforms.outbox.route.topic.replacement"] == "price-updates"


def test_debezium_cli_parser_and_status_helpers():
    cli = _load_debezium_cli()
    parser = cli.build_parser()

    reg = parser.parse_args(["register", "--timeout", "15"])
    assert reg.command == "register"
    assert reg.timeout == 15.0

    stat = parser.parse_args(["status", "--name", "custom"])
    assert stat.command == "status"
    assert stat.name == "custom"

    rst = parser.parse_args(["restart"])
    assert rst.command == "restart"

    dlt = parser.parse_args(["delete"])
    assert dlt.command == "delete"

    assert cli.is_connector_running(
        {"connector": {"state": "RUNNING"}, "tasks": [{"id": 0, "state": "RUNNING"}]}
    )
    assert not cli.is_connector_running(
        {"connector": {"state": "RUNNING"}, "tasks": [{"id": 0, "state": "FAILED"}]}
    )
    assert not cli.is_connector_running({"connector": {"state": "PAUSED"}, "tasks": []})
