import pytest
from erp_sim.ui import (
    extract_api_error,
    format_outbox_rows,
    format_product_rows,
    normalize_price_input,
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1499", "1499.00"),
        ("1499.5", "1499.50"),
        (" 1499,00 ", "1499.00"),
        ("0", "0.00"),
    ],
)
def test_normalize_price_input_valid(raw: str, expected: str):
    assert normalize_price_input(raw) == expected


@pytest.mark.parametrize("raw", ["", "   ", "abc", "-10.00", "12.345", "NaN", "10000000000.00"])
def test_normalize_price_input_invalid(raw: str):
    with pytest.raises(ValueError):
        normalize_price_input(raw)


def test_extract_api_error_messages():
    msg_409_version = extract_api_error(
        409,
        {"detail": {"message": "Версия цены не совпадает", "currentPriceVersion": 4}},
    )
    assert "v4" in msg_409_version

    msg_409_same = extract_api_error(409, {"detail": "Новая цена совпадает с текущей"})
    assert msg_409_same == "Новая цена совпадает с текущей"

    assert extract_api_error(404, {"detail": "Товар не найден"}) == "Товар не найден"
    assert "Некорректные" in extract_api_error(422, {"detail": []})


def test_format_product_rows():
    rows = format_product_rows(
        [
            {
                "id": "SKU-001",
                "name": "Мяч футбольный, размер 5",
                "price": "1299.00",
                "currency": "RUB",
                "priceVersion": 3,
                "updatedAt": "2026-12-09T10:00:00Z",
            }
        ]
    )
    assert len(rows) == 1
    assert rows[0]["id"] == "SKU-001"
    assert rows[0]["rawPrice"] == "1299.00"
    assert rows[0]["priceVersion"] == "v3"
    assert rows[0]["rawVersion"] == 3


def test_format_outbox_rows_handles_statuses_and_modes():
    events = [
        {
            "id": "11111111-1111-1111-1111-111111111111",
            "aggregateId": "SKU-001",
            "payload": {
                "payload": {
                    "oldPrice": "1299.00",
                    "newPrice": "1399.00",
                    "currency": "RUB",
                    "priceVersion": 2,
                }
            },
            "createdAt": "2026-12-09T10:00:00Z",
            "publishedAt": "2026-12-09T10:00:01Z",
            "status": "published",
            "attempts": 0,
            "lastError": None,
        },
        {
            "id": "22222222-2222-2222-2222-222222222222",
            "aggregateId": "SKU-002",
            "payload": {
                "payload": {
                    "oldPrice": "799.00",
                    "newPrice": "849.00",
                    "currency": "RUB",
                    "priceVersion": 2,
                }
            },
            "createdAt": "2026-12-09T10:01:00Z",
            "publishedAt": None,
            "status": "pending",
            "attempts": 0,
            "lastError": None,
        },
        {
            "id": "33333333-3333-3333-3333-333333333333",
            "aggregateId": "SKU-003",
            "payload": {
                "payload": {
                    "oldPrice": "499.00",
                    "newPrice": "549.00",
                    "currency": "RUB",
                    "priceVersion": 2,
                }
            },
            "createdAt": "2026-12-09T10:02:00Z",
            "publishedAt": None,
            "status": "error",
            "attempts": 2,
            "lastError": "timeout",
        },
    ]

    python_rows = format_outbox_rows(events, publisher_mode="python")
    assert [r["statusLabel"] for r in python_rows] == ["Опубликовано", "Ожидает", "Ошибка"]
    assert [r["statusColor"] for r in python_rows] == ["positive", "warning", "negative"]
    assert python_rows[0]["priceChange"] == "1299.00 → 1399.00 RUB"
    assert python_rows[0]["priceVersion"] == "v2"
    assert python_rows[2]["lastError"] == "timeout"

    debezium_rows = format_outbox_rows(events, publisher_mode="debezium")
    assert debezium_rows[1]["statusLabel"] == "WAL / CDC"
    assert debezium_rows[1]["statusColor"] == "info"
