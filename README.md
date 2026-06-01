# Earthquake Data Pipeline

Pet project по data engineering: локальный ETL/ELT-пайплайн для загрузки данных о землетрясениях из USGS API, сохранения raw-слоя в S3-compatible storage, загрузки данных в PostgreSQL DWH и построения простых витрин для BI.

Проект сделан после прохождения видео-урока ментора, но оформлен как самостоятельный репозиторий для портфолио.

## Что внутри

- Apache Airflow для оркестрации пайплайнов.
- MinIO как локальный S3-compatible data lake.
- DuckDB для чтения API/S3 и переноса данных между слоями.
- PostgreSQL как DWH.
- Metabase для BI-визуализаций.
- Docker Compose для локального запуска инфраструктуры.

## Архитектура

```mermaid
flowchart LR
    api["USGS Earthquake API"]
    airflow["Apache Airflow"]
    s3["MinIO / S3 raw layer"]
    ods["PostgreSQL: ods.fct_earthquake"]
    dm_count["PostgreSQL: dm.fct_count_day_earthquake"]
    dm_avg["PostgreSQL: dm.fct_avg_day_earthquake"]
    bi["Metabase"]

    api --> airflow
    airflow --> s3
    s3 --> airflow
    airflow --> ods
    ods --> dm_count
    ods --> dm_avg
    dm_count --> bi
    dm_avg --> bi
```

Поток данных:

1. `raw_from_api_to_s3` забирает CSV из USGS API за дневной интервал и сохраняет его в MinIO в формате Parquet.
2. `raw_from_s3_to_pg` читает Parquet из MinIO, приводит типы и загружает записи в `ods.fct_earthquake`.
3. `fct_count_day_earthquake` считает количество землетрясений за день.
4. `fct_avg_day_earthquake` считает среднюю магнитуду за день.
5. Metabase подключается к PostgreSQL и используется для визуализации витрин.

## Структура проекта

```text
.
├── dags/
│   ├── SQL/
│   │   ├── create_schemas.sql
│   │   └── create_table_ods.sql
│   ├── fct_avg_day_earthquake.py
│   ├── fct_count_day_earthquake.py
│   ├── raw_from_api_to_s3.py
│   └── raw_from_s3_to_pg.py
├── metabase/
│   └── Dockerfile
├── docker-compose.yaml
├── requirements.txt
└── README.md
```

## Требования

- Docker и Docker Compose.
- Python 3.12, если нужно локально работать с зависимостями вне контейнеров.
- Минимум 4 GB RAM для локального запуска Airflow-стека.

## Быстрый старт

Склонировать репозиторий:

```bash
git clone https://github.com/vszimirev/pet_project_earthquake.git
cd pet_project_earthquake
```

Создать локальное виртуальное окружение, если планируется редактировать DAG'и локально:

```bash
python3.12 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

Запустить инфраструктуру:

```bash
docker compose up -d
```

После запуска будут доступны сервисы:

| Сервис | URL | Логин | Пароль |
| --- | --- | --- | --- |
| Airflow | http://localhost:8080 | `airflow` | `airflow` |
| MinIO Console | http://localhost:9001 | `minioadmin` | `minioadmin` |
| Metabase | http://localhost:3000 | задается при первом входе | задается при первом входе |
| PostgreSQL DWH | `localhost:5434` | `postgres` | `postgres` |

Остановить инфраструктуру:

```bash
docker compose down
```

## Настройка перед первым запуском

### 1. MinIO

В MinIO нужно создать bucket:

```text
prod
```

DAG'и сохраняют файлы по пути:

```text
s3://prod/raw/earthquake/<YYYY-MM-DD>/<YYYY-MM-DD>_00-00-00.gz.parquet
```

### 2. Airflow Variables

В Airflow UI нужно создать переменные:

| Variable | Значение для локального запуска |
| --- | --- |
| `access_key` | `minioadmin` |
| `secret_key` | `minioadmin` |
| `pg_password` | `postgres` |
| `download_start_date` | например `2026-01-01` |

`download_start_date` используется как стартовая дата DAG'ов. Airflow запускает пайплайны по дневным интервалам.

### 3. Airflow Connection

Для DAG'ов витрин нужен connection:

| Поле | Значение |
| --- | --- |
| Connection Id | `postgres_dwh` |
| Connection Type | `Postgres` |
| Host | `postgres_dwh` |
| Schema | `postgres` |
| Login | `postgres` |
| Password | `postgres` |
| Port | `5432` |

### 4. Таблицы витрин

ODS-схема и таблица `ods.fct_earthquake` создаются DAG'ом `raw_from_s3_to_pg`.

Таблицы витрин нужно создать в PostgreSQL DWH перед запуском `fct_count_day_earthquake` и `fct_avg_day_earthquake`:

```sql
CREATE SCHEMA IF NOT EXISTS dm;

CREATE TABLE IF NOT EXISTS dm.fct_count_day_earthquake
(
    date date,
    count bigint
);

CREATE TABLE IF NOT EXISTS dm.fct_avg_day_earthquake
(
    date date,
    avg double precision
);
```

## DAG'и

| DAG | Назначение | Зависимость |
| --- | --- | --- |
| `raw_from_api_to_s3` | Загружает данные из USGS API в MinIO | нет |
| `raw_from_s3_to_pg` | Загружает raw-данные из MinIO в ODS-слой PostgreSQL | `raw_from_api_to_s3` |
| `fct_count_day_earthquake` | Обновляет витрину с количеством событий за день | `raw_from_s3_to_pg` |
| `fct_avg_day_earthquake` | Обновляет витрину со средней магнитудой за день | `raw_from_s3_to_pg` |

Все DAG'и настроены на ежедневный запуск в `05:00`.

## Модель данных

### ODS

`ods.fct_earthquake` хранит события землетрясений с приведением основных полей к типам PostgreSQL:

- время события и обновления: `timestamp`;
- координаты, глубина, магнитуда и ошибки измерений: `double precision`;
- счетчики: `integer`;
- справочные и текстовые поля: `varchar`.

DDL находится в [dags/SQL/create_table_ods.sql](dags/SQL/create_table_ods.sql).

### Data Marts

`dm.fct_count_day_earthquake`:

```sql
SELECT
    time::date AS date,
    count(*)
FROM ods.fct_earthquake
GROUP BY 1;
```

`dm.fct_avg_day_earthquake`:

```sql
SELECT
    time::date AS date,
    avg(mag)
FROM ods.fct_earthquake
GROUP BY 1;
```

Витрины обновляются идемпотентно: перед вставкой нового результата за день DAG удаляет из целевой таблицы данные за тот же день.

## Полезные команды

Проверить запущенные контейнеры:

```bash
docker compose ps
```

Посмотреть логи Airflow scheduler:

```bash
docker compose logs -f airflow-scheduler
```

Открыть psql внутри контейнера DWH:

```bash
docker compose exec postgres_dwh psql -U postgres -d postgres
```

Полностью остановить контейнеры и удалить volume Airflow metadata DB:

```bash
docker compose down -v
```

## Что можно улучшить

- Добавить автоматическое создание таблиц `dm` в SQL-скрипты или отдельный init DAG.
- Добавить проверки качества данных: количество строк, диапазоны координат, валидность магнитуды, дубликаты по `id`.
- Настроить алерты Airflow при падениях DAG'ов.
- Вынести секреты из Airflow Variables в secret backend.
- Добавить dbt или SQLFluff для управления SQL-моделями и стилем.
- Добавить CI-проверку синтаксиса DAG'ов.

## Источники

- [USGS Earthquake API](https://earthquake.usgs.gov/fdsnws/event/1/)
- [Описание полей USGS ComCat](https://earthquake.usgs.gov/data/comcat/index.php)
- [Apache Airflow Docker Compose](https://airflow.apache.org/docs/apache-airflow/2.10.5/howto/docker-compose/index.html)
- [Видео-урок, по которому был сделан проект](https://youtu.be/MQPHgUQvKnI)
