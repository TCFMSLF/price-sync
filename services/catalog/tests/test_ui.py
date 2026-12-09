from catalog.ui import CatalogPriceTracker


def test_catalog_price_tracker_highlights_and_expires_changes():
    tracker = CatalogPriceTracker(highlight_seconds=8.0)
    initial = [
        {
            "id": "SKU-001",
            "name": "Мяч футбольный",
            "price": "1299.00",
            "currency": "RUB",
            "priceVersion": 1,
            "updatedAt": "2026-12-05T10:00:00Z",
        }
    ]

    rows_0, changes_0 = tracker.update(initial, now=100.0)
    assert changes_0 == []
    assert rows_0[0]["changed"] is False
    assert rows_0[0]["priceVersion"] == "v1"

    updated = [
        {
            "id": "SKU-001",
            "name": "Мяч футбольный",
            "price": "1399.00",
            "currency": "RUB",
            "priceVersion": 2,
            "updatedAt": "2026-12-05T10:00:05Z",
        }
    ]
    rows_1, changes_1 = tracker.update(updated, now=102.0)
    assert len(changes_1) == 1
    assert changes_1[0]["oldPrice"] == "1299.00"
    assert changes_1[0]["newPrice"] == "1399.00"
    assert rows_1[0]["changed"] is True
    assert rows_1[0]["statusText"] == "было 1299.00 RUB"

    rows_2, changes_2 = tracker.update(updated, now=111.0)
    assert changes_2 == []
    assert rows_2[0]["changed"] is False
    assert rows_2[0]["statusText"] == "актуальна"
