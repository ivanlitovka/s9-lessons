# 📋 Резюме проекта — Инженер данных (DWH)

---

## 🏗 Общая архитектура проекта

```
┌─────────────────────────────────────────────────────────────────┐
│                      Источники данных                            │
│                                                                  │
│   ┌──────────────┐              ┌──────────────────┐            │
│   │    Kafka     │              │  Redis (Valkey)  │            │
│   │  (заказы)    │              │  (справочники)   │            │
│   └──────┬───────┘              └────────┬─────────┘            │
└──────────┼───────────────────────────────┼──────────────────────┘
           │                               │
           ▼                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                    PostgreSQL (DWH)                              │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  STG Layer (сырые данные)                               │    │
│  │  └── stg.order_events                                   │    │
│  └─────────────────────────────────────────────────────────┘    │
│                          ↓                                       │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  DDS Layer (Data Vault)                                 │    │
│  │  Хабы:  h_user, h_product, h_category, h_restaurant,    │    │
│  │         h_order                                          │    │
│  │  Линки: l_order_product, l_product_restaurant,           │    │
│  │         l_product_category, l_order_user                 │    │
│  │  Сателлиты: s_user_names, s_product_names,               │    │
│  │             s_restaurant_names, s_order_cost,            │    │
│  │             s_order_status                               │    │
│  └─────────────────────────────────────────────────────────┘    │
│                          ↓                                       │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  CDM Layer (витрины)                                    │    │
│  │  ├── cdm.user_product_counters   (счётчик по продуктам) │    │
│  │  └── cdm.user_category_counters  (счётчик по категориям)│    │
│  └─────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────┘
                          ↓
┌─────────────────────────────────────────────────────────────────┐
│                    Kubernetes (деплой сервиса)                   │
│  └── Python-сервис (бизнес-логика)                              │
└─────────────────────────────────────────────────────────────────┘
```

---

## 📊 Этап 1: Изучение источников данных

### Redis (Valkey)

- **Хост:** `c-c9qjhf4uimga8imabeos.rw.mdb.yandexcloud.net:6380`
- **SSL:** Да (сертификат `RootCA.pem`)
- **Данные:** Справочник клиентов (104 записи)
- **Структура записи:**
  - `_id` — hex-идентификатор (ключ в Redis)
  - `name` — ФИО клиента
  - `login` — логин клиента
  - `update_ts_utc` — дата обновления

### Kafka

- **Хост:** `rc1a-vcqs0drpfr74mfkk.mdb.yandexcloud.net:9091`
- **Протокол:** `SASL_SSL` + `SCRAM-SHA-512`
- **Пользователь:** `producer_consumer`
- **Топик:** `order-service_orders` (1 partition)
- **Данные:** Заказы (без информации о ресторане и пользователе)

### Написанные классы

#### `RedisClient` (`redis_client.py`)

| Метод | Назначение |
|-------|-----------|
| `set(k, v)` | Запись JSON в Redis |
| `get(k)` | Чтение JSON из Redis |
| `delete(k)` | Удаление ключа |
| `keys(pattern)` | Список ключей по паттерну (SCAN) |
| `exists(k)` | Проверка существования ключа |
| `get_all_by_prefix(prefix)` | Все ключи с префиксом |
| `set_batch(items)` | Массовая запись (pipeline) |
| `delete_batch(keys)` | Массовое удаление |
| `count(pattern)` | Подсчёт ключей |
| `find_by_field(field, value)` | Поиск по полю |

#### `KafkaConsumer` (`kafka_consumer.py`)

| Метод | Назначение |
|-------|-----------|
| `__init__(...)` | Подключение к Kafka (SASL_SSL) |
| `consume(timeout)` | Получение одного сообщения → Dict |

---

## 📊 Этап 2: Проектирование и создание DWH

### STG Layer (1 таблица)

#### `stg.order_events`

```sql
CREATE TABLE stg.order_events (
    id           SERIAL      PRIMARY KEY,
    object_id    INTEGER     NOT NULL UNIQUE,
    object_type  VARCHAR     NOT NULL,
    sent_dttm    TIMESTAMP   NOT NULL,
    payload      JSON        NOT NULL
);
```

---

### DDS Layer — Хабы (5 таблиц)

| Таблица | Бизнес-ключ | Тип |
|---------|-------------|-----|
| `dds.h_user` | `user_id` | `VARCHAR` |
| `dds.h_product` | `product_id` | `VARCHAR` |
| `dds.h_category` | `category_name` | `VARCHAR` |
| `dds.h_restaurant` | `restaurant_id` | `VARCHAR` |
| `dds.h_order` | `order_id` | `INTEGER` + `order_dt` (TIMESTAMP) |

**Типовая структура хаба:**
```sql
CREATE TABLE dds.h_{entity} (
    h_{entity}_pk  UUID        PRIMARY KEY,
    {entity}_id    VARCHAR     NOT NULL UNIQUE,
    load_dt        TIMESTAMP   NOT NULL,
    load_src       VARCHAR     NOT NULL
);
```

---

### DDS Layer — Линки (4 таблицы)

| Таблица | Связь |
|---------|-------|
| `dds.l_order_product` | заказ ↔ продукт |
| `dds.l_product_restaurant` | продукт ↔ ресторан |
| `dds.l_product_category` | продукт ↔ категория |
| `dds.l_order_user` | заказ ↔ пользователь |

**Типовая структура линка:**
```sql
CREATE TABLE dds.l_{entity1}_{entity2} (
    hk_{entity1}_{entity2}_pk  UUID        PRIMARY KEY,
    h_{entity1}_pk             UUID        NOT NULL,
    h_{entity2}_pk             UUID        NOT NULL,
    load_dt                    TIMESTAMP   NOT NULL,
    load_src                   VARCHAR     NOT NULL,
    CONSTRAINT fk_{entity1} FOREIGN KEY (h_{entity1}_pk) REFERENCES dds.h_{entity1}(h_{entity1}_pk),
    CONSTRAINT fk_{entity2} FOREIGN KEY (h_{entity2}_pk) REFERENCES dds.h_{entity2}(h_{entity2}_pk)
);
```

---

### DDS Layer — Сателлиты (5 таблиц)

| Таблица | Хаб | Атрибуты |
|---------|-----|----------|
| `dds.s_user_names` | h_user | `username`, `userlogin` |
| `dds.s_product_names` | h_product | `name` |
| `dds.s_restaurant_names` | h_restaurant | `name` |
| `dds.s_order_cost` | h_order | `cost`, `payment` (DECIMAL(19,5)) |
| `dds.s_order_status` | h_order | `status` (VARCHAR) |

**Типовая структура сателлита:**
```sql
CREATE TABLE dds.s_{entity}_{attr} (
    hk_{entity}_{attr}_hashdiff  UUID        NOT NULL,
    h_{entity}_pk                UUID        NOT NULL,
    -- атрибуты
    load_dt                      TIMESTAMP   NOT NULL,
    load_src                     VARCHAR     NOT NULL,
    CONSTRAINT pk_s_{entity}_{attr} PRIMARY KEY (h_{entity}_pk, load_dt),
    CONSTRAINT fk_h_{entity}_pk FOREIGN KEY (h_{entity}_pk) REFERENCES dds.h_{entity}(h_{entity}_pk)
);
```

---

### CDM Layer (2 витрины)

#### `cdm.user_product_counters`

```sql
CREATE TABLE cdm.user_product_counters (
    id           SERIAL       PRIMARY KEY,
    user_id      UUID         NOT NULL,
    product_id   UUID         NOT NULL,
    product_name VARCHAR      NOT NULL,
    order_cnt    INTEGER      NOT NULL DEFAULT 0 CHECK (order_cnt >= 0)
);
CREATE UNIQUE INDEX idx_user_product_counters_user_product
    ON cdm.user_product_counters (user_id, product_id);
```

#### `cdm.user_category_counters`

```sql
CREATE TABLE cdm.user_category_counters (
    id             SERIAL       PRIMARY KEY,
    user_id        UUID         NOT NULL,
    category_id    UUID         NOT NULL,
    category_name  VARCHAR      NOT NULL,
    order_cnt      INTEGER      NOT NULL DEFAULT 0 CHECK (order_cnt >= 0)
);
CREATE UNIQUE INDEX idx_user_category_counters_user_category
    ON cdm.user_category_counters (user_id, category_id);
```

---

## 📌 Запомненные правила

| Правило | Значение |
|---------|----------|
| ID-ссылки в CDM | `UUID` |
| `object_id` в STG | `INTEGER` |
| Бизнес-ключи в хабах DDS | `VARCHAR` (кроме `order_id` → `INTEGER`) |
| Счётчики | `INTEGER CHECK >= 0` |
| Стоимость | `DECIMAL(19, 5) CHECK >= 0` |
| Перед пересозданием | `DROP TABLE IF EXISTS` |
| Источник данных | `"orders-system-kafka"` |
| Пустая строка между атрибутами и CONSTRAINT | ❌ Не вставлять |

---

## 📈 Итого: создано 17 таблиц

| Слой | Кол-во | Таблицы |
|------|--------|---------|
| STG | 1 | `order_events` |
| DDS (Хабы) | 5 | `h_user`, `h_product`, `h_category`, `h_restaurant`, `h_order` |
| DDS (Линки) | 4 | `l_order_product`, `l_product_restaurant`, `l_product_category`, `l_order_user` |
| DDS (Сателлиты) | 5 | `s_user_names`, `s_product_names`, `s_restaurant_names`, `s_order_cost`, `s_order_status` |
| CDM | 2 | `user_product_counters`, `user_category_counters` |

---

## 🚀 Следующий этап

Разработка **Python-сервиса** для Kubernetes, который будет:

1. 📥 Читать сообщения из Kafka
2. 📦 Парсить и загружать данные в STG
3. 🔍 Обогащать данными из Redis (справочники клиентов)
4. 🏗 Заполнять хабы, линки и сателлиты в DDS
5. 📊 Обновлять витрины в CDM (счётчики заказов)
6. 🐳 Упаковка в Docker-контейнер
7. ☸️ Деплой в Kubernetes

---

## 🛠 Используемые технологии

| Технология | Назначение |
|-----------|-----------|
| Python | Язык разработки сервиса |
| `confluent-kafka` | Работа с Kafka |
| `redis` | Работа с Redis/Valkey |
| PostgreSQL | Хранилище данных (DWH) |
| Docker | Контейнеризация |
| Kubernetes | Оркестрация |
| Yandex Cloud | Облачная инфраструктура |
| Data Vault | Модель данных для DDS |
