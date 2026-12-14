# Telecom Data Pipeline

Воспроизводимый ETL/ELT-пайплайн для синтетических телеком-данных: загрузка из разнородных источников, очистка, автоматические проверки качества, quarantine для плохих записей и аналитические витрины для BI и ML. Хранилище: PostgreSQL.

## Видео

Видеовыступление (6-7 минут) с демонстрацией работы пайплайна: [смотреть на Яндекс Диске](https://disk.yandex.ru/i/y_RyymUaOoepLw)

## Презентация

Файл `docs/telecom_pipeline_slides.pdf` (исходник `docs/telecom_pipeline_slides.pptx`).

## Быстрый старт

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
make up        # PostgreSQL 16 в Docker (порт 55432, БД telecom и telecom_test)
make demo      # генерация данных и 4 запуска пайплайна
make test      # unit- и интеграционные тесты (DuckDB, без сервера)
make test-pg   # те же тесты на PostgreSQL (БД telecom_test)
```

Без Make: `python -m telecom_etl generate && python -m telecom_etl run`. Требуется Python 3.10+ и Docker (или свой PostgreSQL 14+).

Подключение задаётся переменной `TELECOM_DB_URL`, по умолчанию `postgresql://telecom:telecom@127.0.0.1:55432/telecom` (порт 55432, чтобы не конфликтовать с другими PostgreSQL на 5432). Для локальной отладки без сервера можно указать `duckdb:///path/to/file.duckdb`: SQL общий для обоих движков.

## Источники

| Источник | Формат | Режим | Файлы |
|---|---|---|---|
| Network KPI | CSV | incremental, 3 батча | `kpi_batch_01..03.csv` |
| Network Events | JSON | incremental, 2 батча | `events_batch_01..02.json` |
| Network Infrastructure | CSV | batch (полный справочник) | `infrastructure.csv` |
| Справочник регионов | JSON | batch | `regions.json` |

Выданный датасет `Telecom_Network_Data_Data_Engineer.csv` содержит только KPI по 5 вышкам (721 час, 3605 строк) и поля `tower_id`, `users_connected`, `download_speed`, `upload_speed`, `latency`, `weather`, `congestion`. В нём нет region, technology, packet_loss, prb_utilization, событий и инфраструктуры, поэтому `python -m telecom_etl generate`:

- берёт реальные ряды этих 5 вышек как ячейки `C0001..C0005` (`download_speed` становится `throughput`);
- достраивает до 30 ячеек остальные ряды с теми же распределениями (всего ~21 тыс. часовых измерений);
- выводит `traffic_volume`, `packet_loss`, `prb_utilization` из `users_connected`, скорости и `congestion` с шумом (формулы в `generate.py`), это синтетика;
- создаёт справочник из 500 ячеек, 1500 событий и справочник регионов с алиасами;
- намеренно вносит дефекты (~2 процента строк): дубликаты, пропуски, значения вне диапазона, несуществующие ячейки, разные форматы времени, `LTE` вместо `4G`, будущие даты, невалидные severity и статусы, запоздавшие записи.

Seed равен 42, файлы побайтово одинаковы при каждой генерации.

## Архитектура

```
data/raw -> bronze (как есть: строки + file/sha256/loaded_at)
         -> silver (типы, очистка, PK, upsert)  -> meta.quarantine
         -> gold   (витрины, пересборка)        -> meta.dq_results
```

| Схема | Таблицы |
|---|---|
| bronze | `kpi`, `events`, `infrastructure`, `regions` |
| silver | `kpi`, `events`, `infrastructure`, `regions`, `region_alias` |
| gold | `kpi_cell_daily`, `region_tech_daily`, `cell_hourly_features`, `incident_log`, `dq_summary`, `quarantine_summary` |
| meta | `file_registry`, `pipeline_runs`, `pipeline_steps`, `quarantine`, `dq_results` |

Подробнее в [docs/architecture.md](docs/architecture.md).

## Оркестрация

Свой оркестратор (`telecom_etl/orchestrator.py`): шаги `ingest_reference`, `ingest_facts`, `quality_checks`, `build_marts`, `report`.

- Логи идут в консоль и `logs/pipeline.log`, статусы шагов и попыток пишутся в `meta.pipeline_steps`.
- Шаг повторяется до `TELECOM_MAX_RETRIES` раз с растущей паузой.
- Файл обрабатывается в одной транзакции. Ошибка откатывает bronze, silver, quarantine и DQ этого файла, остальные файлы продолжают грузиться. Запуск получает статус `partial` и код выхода 2. Падение шага даёт `failed` и код 1.
- Расписание: `python -m telecom_etl run --every 3600` или cron `0 * * * * cd /path && python -m telecom_etl run`.
- Эмуляция поступления данных: `run --until-batch 1`, затем `--until-batch 2`, затем полный `run`.

## Повторный запуск без дублей

- Файлы регистрируются по SHA-256 в `meta.file_registry`. Неизменившийся файл пропускается.
- Silver пишется через `INSERT ... ON CONFLICT DO UPDATE` по первичному ключу (`cell_id, ts`, `event_id`). Запоздавшие и исправленные записи обновляют существующие строки: в демо около 470 исправленных KPI-записей и 40 событий, у которых статус стал `resolved`.
- `run --force` переобрабатывает файлы: перед загрузкой удаляются bronze, quarantine и DQ этого файла.
- Gold пересобирается целиком в одной транзакции.
- `python -m telecom_etl reset --yes` удаляет схемы bronze, silver, gold, meta.

## Качество данных

| Измерение | Проверки |
|---|---|
| Полнота | обязательные ключи и метрики; пропуски `packet_loss` и `prb_utilization` заполняются медианой ячейки с флагом `is_imputed`; часовые разрывы (`hourly_gaps`) |
| Уникальность | дубли `(cell_id, ts)`, `event_id`, `cell_id` (остаётся последняя версия) |
| Допустимые диапазоны | throughput, latency, traffic_volume, packet_loss и prb_utilization 0..100 |
| Ссылочная целостность | `cell_id` есть в справочнике, регион распознаётся по алиасам |
| Свежесть | отставание ячейки от reference time, свежесть источников, события не из будущего |
| Схема | обязательные колонки (иначе файл отклоняется), лишние колонки фиксируются |
| Согласованность | технология и регион в KPI приводятся к справочнику, число правок фиксируется |

Для каждой проверки считаются `total`, `failed`, `fail_rate`. Статус: `pass` при 0 ошибок, `warn` при доле до 5 процентов (`TELECOM_DQ_WARN_RATE`), иначе `fail`. Отбракованные строки попадают в `meta.quarantine` с причиной и исходным содержимым в JSON.

Reference time задан константой `TELECOM_REFERENCE_NOW` (по умолчанию `2025-01-31 06:00:00`), иначе свежесть на статичных данных не воспроизвести. Ячейка `C0030` намеренно «замолкает» 20 января, поэтому `freshness_cell_lag` даёт предупреждение.

## Витрины

- `gold.kpi_cell_daily`: KPI по ячейке и суткам (средние, p95 задержки, трафик, часы нарушения SLA, полнота).
- `gold.region_tech_daily`: агрегаты по региону, технологии и дню плюс инциденты.
- `gold.cell_hourly_features`: часовой датасет для ML с лагами, скользящими средними за 24 часа, календарными признаками и таргетом `incident_flag`.
- `gold.incident_log`: журнал инцидентов с атрибутами ячейки и KPI в момент события.
- `gold.dq_summary`, `gold.quarantine_summary`: журнал качества данных.

Пороги SLA (latency 150 мс, packet_loss 2 процента, PRB 85 процентов) заданы в `config.py`. Примеры запросов лежат в `telecom_etl/sql/analytics_examples.sql`. После каждого запуска формируется `reports/pipeline_report.md`.

## Результаты демо-прогона

Источники дают 21 953 строки KPI, 1 550 записей событий, 506 строк справочника. После очистки в silver 21 066 KPI-измерений, 1 460 событий и 497 ячеек, в quarantine 480 записей. Повторный запуск пропускает все 7 файлов, число строк не меняется. 

## Тесты

`make test` запускает 45 тестов: правила очистки, идемпотентность, `--force`, инкрементальная загрузка равна полной, изоляция битых файлов, откат транзакции, retry шагов, детерминизм генерации, содержимое витрин, а также проверка, что SQL витрин не содержит DuckDB-специфичных конструкций, и проверка SQL `ON CONFLICT` для PostgreSQL на подменённом соединении.

## Ограничения

- Все 45 тестов проходят на PostgreSQL 16 (Docker, Windows 10, Python 3.12) и на DuckDB. Числа демо-прогона и `reports/pipeline_report.md` получены на DuckDB-движке.
- Данные синтетические, зависимости между метриками (например, `packet_loss` и `prb_utilization`) искусственные.
- Импутация медианой ячейки в рамках батча простая и помечается флагом `is_imputed`.
- Пороги DQ подобраны под эти данные и seed.
