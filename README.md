# Итоговое ДЗ. Модуль 4 (экзамен) — ETL-процессы

**Студент:** Кислощаев Михаил Константинович
**Тема:** Реализация ETL-процесса в Yandex Cloud
**Бакет:** `etl-module-misha`

---

## Структура репозитория

```
.
├── README.md
├── task1_datatransfer/
│   └── create_table.yql
├── task2_airflow_dataproc/
│   ├── dag.py
│   └── pyspark_job.py
├── task3_kafka_pyspark/
│   ├── kafka_producer.py
│   └── pyspark_streaming.py
└── screenshots/
```

---

## Задание 1. Yandex Data Transfer (YDB → Object Storage)

**Что сделано:**
- Создана serverless-база Managed Service for YDB `etl-ydb` в папке `b1glnb1v610hndhsn056`.
- Создана таблица `transactions_v2` (скрипт `task1_datatransfer/create_table.yql`).
- Загружено ~350 000 строк через YDB CLI.
- Настроены эндпоинты Data Transfer: источник — YDB, приёмник — Object Storage (`etl-module-misha`).
- Трансфер типа **Copy** выполнен, статус `Завершён`, данные выгружены в папку `2026/` бакета.

**Скриншоты:** `screenshots/task1_transfer_done.png`

---

## Задание 2. Автоматизация Data Processing через Apache Airflow

**Что сделано:**
- Создан кластер Managed Service for Apache Airflow `etl-airflow`.
- DAG `dataproc_applications_etl` загружен в `s3://etl-module-misha/dags/dag.py`.
- DAG выполняет 3 шага: создаёт временный кластер Data Processing → запускает PySpark-задание → удаляет кластер.
- PySpark-задание (`pyspark_job.py`) читает `input/applications.csv`, считает агрегаты по дате/региону/продукту/статусу, записывает результат в `output/applications_agg/` (parquet) и `output/applications_agg_csv/` (csv).
- Все 3 таски DAG завершились зелёным.

**Скриншоты:** `screenshots/task2_dag_success.png`

---

## Задание 3. Apache Kafka + PySpark Structured Streaming

**Что сделано:**
- Создан кластер Managed Service for Apache Kafka `etl-kafka`, топик `applications` (2 партиции).
- Пользователь `producer_user` с правами на топик.
- Producer (`kafka_producer.py`) отправил **80 000 JSON-сообщений (~24 МБ)** в топик.
- Создан кластер Data Processing `etl-spark-kafka`, запущено PySpark Structured Streaming задание (`pyspark_streaming.py`):
  - читает топик `applications` через SASL_SSL/SCRAM-SHA-512
  - разворачивает вложенный JSON в плоскую таблицу
  - пишет parquet в `s3://etl-module-misha/kafka_output/applications_flat/`
- Результат: 2 parquet-файла (~600 КБ каждый) в бакете.

**Скриншоты:** `screenshots/task3_kafka_monitoring.png`, `screenshots/task3_spark_job.png`, `screenshots/task3_s3_output.png`

---

## Задание 4. Визуализация в DataLens

**Что сделано:**
- Создан воркбук `ETL Module 4` в DataLens.
- Подключение типа **Файлы**, загружен CSV из результатов Задания 2 (`applications_agg.csv`).
- Создан датасет `applications_agg`.
- Построены 3 чарта:
  1. **Заявки по регионам** — столбчатая диаграмма (`region_code` / `applications_cnt`)
  2. **Статусы решений** — круговая диаграмма (`decision_status` / `applications_cnt`)
  3. **Средний скор по продуктам** — столбчатая диаграмма (`product_type` / `avg_credit_score`)
- Собран дашборд `ETL Dashboard` со всеми тремя чартами.

**Скриншоты:** `screenshots/task4_datalens_dashboard.png`

---

## Использованные сервисы Yandex Cloud

| Сервис | Назначение |
|--------|-----------|
| Managed Service for YDB | Источник данных (транзакции) |
| Data Transfer | Выгрузка YDB → Object Storage |
| Object Storage (S3) | Хранилище данных и скриптов |
| Managed Service for Apache Airflow | Оркестрация ETL-пайплайна |
| Data Processing (Spark/HDFS/YARN) | PySpark-задания |
| Managed Service for Apache Kafka | Стриминг сообщений |
| DataLens | Визуализация результатов |

---

## Примечание

Все облачные ресурсы после выполнения остановлены/удалены для экономии гранта.
