# Price Sync

Механизм «Триггер на изменение цен в ERP»: изменение цены в ERP публикуется событием в Kafka-топик `price-updates`, consumer обновляет цену в онлайн-каталоге.

## Цель

Обеспечить синхронность цен между ERP и e-commerce и снизить риск рассинхронов.

## Ожидаемый результат

- события не теряются: outbox, at-least-once, идемпотентный consumer;
- end-to-end latency p95 около 95 мс на локальном демо;
- цена в каталоге обновляется в реальном времени;
- мониторинг p99 latency, Consumer Lag и настраиваемые оповещения.

Проверка задержки: `uv run python scripts/demo.py measure --count 30`.

## Запуск

```bash
make install
make demo-reset