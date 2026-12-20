# Hotel Analytics DAG (Airflow + PySpark)

Ежедневный пайплайн обработки данных о бронированиях отеля:
загрузка CSV → обогащение (PySpark) → 6 аналитических запросов (параллельно) → проверка непустых результатов → итоговый статус DAG.

## Структура проекта

- `dags/hotel_analytics_dag.py` — DAG Airflow
- `scripts/` — скрипты PySpark (`common.py`, `prepare_data.py`, `query1..query6`)
- `data/` — исходные CSV (`bookings.csv`, `clients.csv`, `meal_plans.csv`, `room_types.csv`)
- `output/` — результаты (CSV + parquet `prepared_bookings`)
- `Dockerfile` — Airflow 2.9.3 + JDK 17 + Spark 3.5.1 + PySpark
- `docker-compose.yaml` — postgres + webserver + scheduler + init

## Запуск

```bash
# 1. Инициализация (сборка образа, создание БД и пользователя airflow/airflow)
docker compose up airflow-init

# 2. Запуск сервисов
docker compose up -d

# 3. Открыть UI
open http://localhost:8080   # логин: airflow / пароль: airflow

