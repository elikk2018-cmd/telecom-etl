# Отчёт о запуске пайплайна

Reference time: `2025-01-31 06:00:00`

## Объёмы по слоям

| table | rows |
|---|---|
| bronze.kpi | 21953 |
| bronze.events | 1550 |
| bronze.infrastructure | 506 |
| silver.kpi | 21066 |
| silver.events | 1460 |
| silver.infrastructure | 497 |
| meta.quarantine | 480 |
| gold.kpi_cell_daily | 917 |
| gold.region_tech_daily | 434 |
| gold.cell_hourly_features | 21066 |
| gold.incident_log | 1460 |

## Обработанные файлы

| source_file | entity | status | rows_in | rows_ok | rows_quarantined |
|---|---|---|---|---|---|
| events_batch_01.json | events | done | 757 | 730 | 27 |
| events_batch_02.json | events | done | 793 | 769 | 24 |
| infrastructure.csv | infrastructure | done | 506 | 497 | 9 |
| kpi_batch_01.csv | kpi | done | 10854 | 10644 | 210 |
| kpi_batch_02.csv | kpi | done | 7091 | 6952 | 139 |
| kpi_batch_03.csv | kpi | done | 4008 | 3937 | 71 |
| regions.json | regions | done | 8 | 8 | 0 |

## Проверки качества (сработавшие и свежесть)

| entity | rule | dimension | total_checked | total_failed | fail_pct | status |
|---|---|---|---|---|---|---|
| kpi | hourly_gaps | completeness | 21364.0 | 298.0 | 1.3949 | warn |
| kpi | duplicate_cell_ts | uniqueness | 21641.0 | 108.0 | 0.4991 | warn |
| kpi | null_packet_loss_imputed | completeness | 21533.0 | 108.0 | 0.5016 | warn |
| kpi | null_prb_utilization_imputed | completeness | 21533.0 | 64.0 | 0.2972 | warn |
| kpi | null_throughput | completeness | 21786.0 | 63.0 | 0.2892 | warn |
| kpi | unknown_cell_id | referential_integrity | 21891.0 | 63.0 | 0.2878 | warn |
| kpi | invalid_timestamp | validity | 21933.0 | 42.0 | 0.1915 | warn |
| kpi | type_error_traffic_volume | validity | 21828.0 | 42.0 | 0.1924 | warn |
| kpi | null_traffic_volume | completeness | 21828.0 | 42.0 | 0.1924 | warn |
| kpi | out_of_range_latency | validity | 21723.0 | 42.0 | 0.1933 | warn |
| kpi | out_of_range_packet_loss | validity | 21681.0 | 40.0 | 0.1845 | warn |
| kpi | technology_mismatch_corrected | consistency | 21533.0 | 39.0 | 0.1811 | warn |
| kpi | null_cell_id | completeness | 21953.0 | 20.0 | 0.0911 | warn |
| events | unknown_cell_id | referential_integrity | 1538.0 | 17.0 | 1.1053 | warn |
| events | missing_description_filled | completeness | 1499.0 | 14.0 | 0.934 | warn |
| events | duplicate_event_id | uniqueness | 1509.0 | 10.0 | 0.6627 | warn |
| infrastructure | duplicate_cell_id | uniqueness | 503.0 | 6.0 | 1.1928 | warn |
| events | event_timestamp_in_future | freshness | 1544.0 | 6.0 | 0.3886 | warn |
| events | invalid_resolution_status | validity | 1515.0 | 6.0 | 0.396 | warn |
| infrastructure | missing_vendor_filled | completeness | 497.0 | 6.0 | 1.2072 | warn |
| events | null_event_timestamp | completeness | 1550.0 | 6.0 | 0.3871 | warn |
| events | invalid_severity | validity | 1521.0 | 6.0 | 0.3945 | warn |
| infrastructure | installation_date_in_future | validity | 505.0 | 2.0 | 0.396 | warn |
| infrastructure | unknown_region | referential_integrity | 506.0 | 1.0 | 0.1976 | warn |
| kpi | freshness_cell_lag | freshness | 30.0 | 1.0 | 3.3333 | warn |
| kpi | freshness_source | freshness | 1.0 | 0.0 | 0.0 | pass |
| events | freshness_source | freshness | 1.0 | 0.0 | 0.0 | pass |

## Quarantine по причинам

| entity | reason | rows_quarantined |
|---|---|---|
| kpi | duplicate_cell_ts | 108 |
| kpi | null_throughput | 63 |
| kpi | unknown_cell_id | 63 |
| kpi | invalid_timestamp | 42 |
| kpi | null_traffic_volume | 42 |
| kpi | out_of_range_latency | 42 |
| kpi | out_of_range_packet_loss | 40 |
| kpi | null_cell_id | 20 |
| events | unknown_cell_id | 17 |
| events | duplicate_event_id | 10 |
| infrastructure | duplicate_cell_id | 6 |
| events | event_timestamp_in_future | 6 |
| events | null_event_timestamp | 6 |
| events | invalid_severity | 6 |
| events | invalid_resolution_status | 6 |
| infrastructure | installation_date_in_future | 2 |
| infrastructure | unknown_region | 1 |

## Примеры отброшенных записей

| entity | reason | source_file | payload |
|---|---|---|---|
| events | duplicate_event_id | events_batch_01.json | {"event_id": "E001295", "cell_id": "C0253", "event_timestamp": "2025-01-06 21:30:58", "event_type": "LINK_DOWN |
| events | event_timestamp_in_future | events_batch_01.json | {"event_id": "E000572", "cell_id": "C0010", "event_timestamp": "2031-01-01 00:00:00", "event_type": "LINK_DOWN |
| events | invalid_resolution_status | events_batch_01.json | {"event_id": "E000536", "cell_id": "C0315", "event_timestamp": "2025-01-07 05:59:40", "event_type": "CONGESTIO |
| events | invalid_severity | events_batch_01.json | {"event_id": "E000517", "cell_id": "C0103", "event_timestamp": "2025-01-10 11:18:47", "event_type": "HIGH_TEMP |
| events | null_event_timestamp | events_batch_01.json | {"event_id": "E001028", "cell_id": "C0029", "event_type": "LINK_DOWN", "severity": "critical", "description":  |
| events | unknown_cell_id | events_batch_01.json | {"event_id": "E000780", "cell_id": "C0243", "event_timestamp": "2025-01-02 16:05:44", "event_type": "CONGESTIO |
| infrastructure | duplicate_cell_id | infrastructure.csv | {"cell_id": "C0104", "region": "Приморский край", "city": "Находка", "technology": "5G", "installation_date":  |
| infrastructure | installation_date_in_future | infrastructure.csv | {"cell_id": "C0243", "region": "Краснодарский край", "city": "Сочи", "technology": "5G", "installation_date":  |
| infrastructure | unknown_region | infrastructure.csv | {"cell_id": "C0257", "region": "Атлантида", "city": "Набережные Челны", "technology": "4G", "installation_date |
| kpi | duplicate_cell_ts | kpi_batch_01.csv | {"cell_id": "C0027", "timestamp": "2025-01-13 09:00:00", "technology": "4G", "region": "Санкт-Петербург", "tra |
| kpi | invalid_timestamp | kpi_batch_01.csv | {"cell_id": "C0007", "timestamp": "not-a-date", "technology": "5G", "region": "Санкт-Петербург", "traffic_volu |
| kpi | null_cell_id | kpi_batch_01.csv | {"timestamp": "2025-01-03 15:00:00", "technology": "5G", "region": "Свердловская область", "traffic_volume": " |
| kpi | null_throughput | kpi_batch_01.csv | {"cell_id": "C0025", "timestamp": "2025-01-03 21:00:00", "technology": "5G", "region": "Свердловская область", |
| kpi | null_traffic_volume | kpi_batch_01.csv | {"cell_id": "C0030", "timestamp": "2025-01-02 10:00:00", "technology": "4G", "region": "Москва", "traffic_volu |
| kpi | out_of_range_latency | kpi_batch_01.csv | {"cell_id": "C0023", "timestamp": "2025-01-01 03:00:00", "technology": "5G", "region": "Самарская область", "t |
| kpi | out_of_range_packet_loss | kpi_batch_01.csv | {"cell_id": "C0004", "timestamp": "2025-01-06 11:00:00", "technology": "5G", "region": "Свердловская область", |
| kpi | unknown_cell_id | kpi_batch_01.csv | {"cell_id": "C9999", "timestamp": "2025-01-15 14:00:00", "technology": "4G", "region": "Свердловская область", |

## Пример: ячейки с наибольшим числом SLA-нарушений

| cell_id | region | technology | sla_breach_hours | latency_p95_avg | prb_avg |
|---|---|---|---|---|---|
| C0010 | Приморский край | 4G | 229.0 | 185.5 | 37.5 |
| C0006 | Краснодарский край | 5G | 221.0 | 182.4 | 37.6 |
| C0021 | Краснодарский край | 4G | 220.0 | 183.9 | 38.7 |
| C0022 | Свердловская область | 4G | 220.0 | 180.0 | 38.3 |
| C0029 | Республика Татарстан | 5G | 217.0 | 179.6 | 37.0 |
| C0016 | Самарская область | 4G | 215.0 | 179.1 | 40.0 |
| C0015 | Новосибирская область | 4G | 214.0 | 182.3 | 39.3 |
| C0023 | Самарская область | 5G | 214.0 | 182.9 | 39.2 |
| C0026 | Москва | 4G | 212.0 | 183.5 | 39.0 |
| C0019 | Республика Татарстан | 4G | 211.0 | 182.6 | 38.5 |

## Пример: регион и технология

| region | technology | throughput_avg | latency_p95 | sla_breach_pct | incidents |
|---|---|---|---|---|---|
| Приморский край | 4G | 54.6 | 185.5 | 31.21 | 81.0 |
| Самарская область | 4G | 53.2 | 185.3 | 30.31 | 97.0 |
| Краснодарский край | 5G | 52.8 | 182.4 | 30.09 | 67.0 |
| Краснодарский край | 4G | 52.5 | 185.6 | 29.81 | 123.0 |
| Свердловская область | 4G | 52.6 | 187.0 | 29.22 | 155.0 |
| Самарская область | 5G | 53.4 | 182.9 | 29.12 | 60.0 |
| Новосибирская область | 4G | 52.0 | 183.7 | 28.65 | 106.0 |
| Санкт-Петербург | 5G | 53.0 | 176.4 | 28.59 | 51.0 |
| Москва | 4G | 51.6 | 187.0 | 28.25 | 142.0 |
| Республика Татарстан | 4G | 53.1 | 188.4 | 28.25 | 161.0 |
| Республика Татарстан | 5G | 51.9 | 181.7 | 28.08 | 84.0 |
| Москва | 5G | 52.0 | 187.3 | 27.64 | 69.0 |

## Пример: открытые критические инциденты

| event_id | cell_id | event_ts | event_type | severity | region | latency_at_event | prb_at_event |
|---|---|---|---|---|---|---|---|
| E000081 | C0004 | 2025-01-01 00:45:14 | HIGH_TEMPERATURE | critical | Свердловская область | 65.745 | 16.19 |
| E000645 | C0465 | 2025-01-02 09:56:41 | LINK_DOWN | critical | Приморский край |  |  |
| E000549 | C0003 | 2025-01-02 14:50:31 | HANDOVER_FAILURE | critical | Республика Татарстан | 93.178 | 12.792 |
| E001335 | C0025 | 2025-01-03 20:38:48 | HIGH_TEMPERATURE | critical | Свердловская область | 136.489 | 63.082 |
| E000466 | C0047 | 2025-01-04 01:00:16 | HIGH_TEMPERATURE | critical | Новосибирская область |  |  |
| E001248 | C0011 | 2025-01-06 04:13:09 | LINK_DOWN | critical | Новосибирская область | 194.27 | 43.043 |
| E000255 | C0008 | 2025-01-06 23:39:28 | POWER_FAILURE | critical | Свердловская область | 97.446 | 30.333 |
| E001310 | C0024 | 2025-01-07 04:10:02 | LINK_DOWN | critical | Краснодарский край | 83.389 | 4.113 |
| E000002 | C0138 | 2025-01-08 15:06:40 | CONGESTION_ALARM | critical | Санкт-Петербург |  |  |
| E001422 | C0030 | 2025-01-09 06:29:11 | POWER_FAILURE | critical | Москва | 131.867 | 49.274 |
