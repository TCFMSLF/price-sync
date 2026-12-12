import importlib.util
from decimal import Decimal
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parents[3] / "scripts" / "demo.py"


def load_demo():
    spec = importlib.util.spec_from_file_location("demo_script", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_patch_price_retries_after_version_conflict(monkeypatch):
    demo = load_demo()
    calls = []
    responses = iter(
        [
            (409, {"detail": {"message": "конфликт", "currentPriceVersion": 7}}),
            (200, {"priceVersion": 8, "newPrice": "900.00"}),
        ]
    )

    def fake_request(method, url, payload=None):
        calls.append(payload)
        return next(responses)

    monkeypatch.setattr(demo, "request_json", fake_request)

    result = demo.patch_price("http://erp", "SKU-001", Decimal("900.00"), 1)

    assert result["priceVersion"] == 8
    assert calls[1]["expectedPriceVersion"] == 7


def test_patch_price_reports_unchanged_price(monkeypatch):
    demo = load_demo()
    monkeypatch.setattr(
        demo,
        "request_json",
        lambda *args, **kwargs: (409, {"detail": "Новая цена совпадает с текущей"}),
    )

    with pytest.raises(demo.PriceUnchanged):
        demo.patch_price("http://erp", "SKU-001", Decimal("900.00"), 1)


def test_wait_for_catalog_verifies_sku_price_currency_and_version(monkeypatch):
    demo = load_demo()
    monkeypatch.setattr(
        demo,
        "request_json",
        lambda *args, **kwargs: (
            200,
            {
                "id": "SKU-001",
                "price": "1550.00",
                "currency": "RUB",
                "priceVersion": 5,
            },
        ),
    )

    result = demo.wait_for_catalog(
        "http://catalog",
        "SKU-001",
        5,
        expected_price="1550.00",
        expected_currency="RUB",
        timeout=1.0,
    )
    assert result["price"] == "1550.00"


@pytest.mark.parametrize(
    "bad_body,expected_msg",
    [
        (
            {"id": "SKU-999", "price": "1550.00", "currency": "RUB", "priceVersion": 5},
            "неверный SKU",
        ),
        (
            {"id": "SKU-001", "price": "1400.00", "currency": "RUB", "priceVersion": 5},
            "цена для SKU-001 не совпала",
        ),
        (
            {"id": "SKU-001", "price": "1550.00", "currency": "USD", "priceVersion": 5},
            "неверную валюту",
        ),
    ],
)
def test_wait_for_catalog_rejects_mismatched_fields(monkeypatch, bad_body, expected_msg):
    demo = load_demo()
    monkeypatch.setattr(demo, "request_json", lambda *args, **kwargs: (200, bad_body))

    with pytest.raises(demo.DemoError, match=expected_msg):
        demo.wait_for_catalog(
            "http://catalog",
            "SKU-001",
            5,
            expected_price="1550.00",
            expected_currency="RUB",
            timeout=1.0,
        )
