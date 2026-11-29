# Отчет по практической №2

## Вариант и задача

| Поле           | Значение                                            |
| -------------- | --------------------------------------------------- |
| ФИО            | Косачев Егор Сергеевич                              |
| Тема           | 1 CDC -> SCD -> Lakehouse                           |
| Состав решения | PgSQL, Debezium, Kafka, Spark, Iceberg, Trino, Silo |
| Данные, объем  | Пять счетов, случайные изменения каждые 5 секунд    |

## Источники и сбособы сбора

| Источник | Тип | Способ сбора |
| -------- | --- | ------------ |
| Данные о счетах | SQL таблица | Обновляется генератором по таймеру |
| CDC-события | Поток | Debezium читает из WAL базы данных и кладет в кафку |
| Полный лог изменений | Поток | Spark берет CDC из кафки и кладет в бронзовый слой |
| SCD2-записи | батчи | Spark читает логи из бронзового слоя и собирает SCD2 |

## Архитектура

![Архитектурна диаграмма](./architecture.png)

## Docker
Для запуска всех необходимых контейнеров используется **docker compose**. Между
контейнерами настроены зависимости так, чтобы контейнеры запускались и
останавливались строго в верном порядке.

Все описаные контейнеры полнолстью реализованы и работают.

```mermaid
---
title: Docker compose container dependencies
---
flowchart LR
    pg-src[(postgres-source)]
    kafka[[Kafka]]
    kafka-connect
    kafka-ui
    data-generator@{shape: sl-rect}
    silo@{shape: bucket}
    silo-init
    pg-ctl[(postgres-catalog)]
    lakekeeper-migrate
    lakekeeper
    lakekeeper-init
    spark
    trino

    pg-src -- healthy --> kafka-connect
    kafka -- started --> kafka-connect
    kafka -- started --> kafka-ui
    silo -- healthy --> silo-init
    pg-ctl -- healthy --> lakekeeper-migrate
    lakekeeper-migrate -- completed --> lakekeeper
    lakekeeper -- healthy --> lakekeeper-init
    silo-init -- completed --> lakekeeper-init
    kafka -- started --> spark
    kafka-connect -- started --> spark
    lakekeeper -- started --> spark
    lakekeeper-init -- completed --> trino
```

| Контейнер | Образ / Технология | Зачем нужен |
| --------- | ------------------ | ----------- |
| `postgres-source` | PostgreSQL | Хранит исходные данные о счетах и их текущий статус |
| `kafka` | `debezium/kafka` | Хранит CDC-события, которые публикует Debezium |
| `kafka-connect` | `debezium/connect` | Читает WAL из `postgres-source` и передает CDC-события в `kafka` |
| `kafka-ui` | `provectuslabs/kafka-ui` | Позволяет посмотреть содержимое топиков `kafka` через веб-интерфейс |
| `data-generator` | Python | Льет данные в `postgres-source` (один `UPDATE` каждые несколько секунд) |
| `silo` | PGSTY Silo | Хранит паркетники `iceberg` |
| `silo-init` | PGSTY Silo | Одноразовый контейнер, создает бакет `lakehouse` в `silo` |
| `postgres-catalog` | PostgreSQL | Хранит метаданные `iceberg` |
| `lakekeeper-migrate` | `lakekeeper` | Применяет необходимые миграции к `postgres-catalog` |
| `lakekeeper` | `lakekeeper` | Основной контейнер `iceberg`, управляет данными в Lakehouse |
| `lakekeeper-init` | `curl` | Одноразовый контейнер, создает warehouse в `lakekeeper` |
| `spark` | Apache Spark | Берет записи из кафки, обрабатывает их и кладет в Lakehouse. В бронзовый слой идут чистые сообщения, в серебряный — обработанные под SCD2 |
| `trino` | Trino | Предоставляет SQL-интерфейс для Lakehouse |

### Как запустить

Первым делом надо запустить все контейнеры:
```sh
docker compose up -d
```
Затем инициализиовать `postgres-source` (только при первом запуске):
```sh
docker compose --profile tools run --rm data-generator --init-only
```
Потом зарегистрировать Debezium connector, чтобы Debezium знал, где читать данные (только при первом запуске):
```sh
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data @debezium/accounts-connector.json
```

Важно: следующие три шага занимают терминал и выполнение прервется, если нажать `Ctrl+C`, поэтому нужно запускать их в отлдельных окнах/вкладках терминала!

После того как коннектор зарегистрирован, Spark сможет получать CDC-события из БД.
Чтобы обрабатывать эти события, нужно **в отдельном терминале** запустить джобы;
сначала для бронзы:
```sh
docker compose exec spark bash -lc '
  JARS=$(find /opt/spark/custom-jars -name "*.jar" -type f | sort | paste -sd, -)

  /opt/spark/bin/spark-submit \
    --jars "$JARS" \
    /opt/spark/jobs/bronze_ingestion.py
'
```
Затем для серебра, **тоже в отдельном терминале**:
```sh

docker compose exec spark bash -lc '
  JARS=$(find /opt/spark/custom-jars -name "*.jar" -type f | sort | paste -sd, -)

  /opt/spark/bin/spark-submit \
    --jars "$JARS" \
    /opt/spark/jobs/silver_scd2.py
'
```
Теперь можно запустить генерацию данных:

```sh
docker compose --profile tools run --rm data-generator --stream --interval 5
```
Последним числом можно регулировать задержку между изменениями (в секундах).

## Описание

Изменения в данных о 5 счетах генерируются случайно (смена владельца + изменение статуса)
и сохраняются в операционной БД (`postgres-source`). Debezium читает изменения из
WAL базы данных и создает CDC-события в кафке. На Apache Spark запущено две джобы:

0. `bronze_ingestion` читает кафку и записывает данные в Lakehouse без изменений, как логи
0. `silver_scd2` читает данные из бронзового слоя по микробатчам и преобразует их в нормальный SCD2 в Silver-слое

Данные можно читать из Lakehouse через Trino (например в Dbeaver)

## Дополнение — Apache Superset

Чтобы можно было посмотреть на содержимое SCD2, я добавил в систему контейнер
Apache Superset и создал дэшборд с диграммой Ганта, которая показывает, кто был
владельцем счета в каждый момент времени, и количество версий.

![Скриншот дэшборда в Superset](./superset-dashboard.jpg)

## Вывод

В ходе выполнения лабораторной работы я изучил принципы CDC, SCD2, поработал с
Kafka, Apache Spark, Debezium и Lakekeeper. В результате я получил рабочее решение
для просмотра истории часто изменяющихся данных, которое позволяет за разумное время
получить исторические данные (до изменений).

Десерта не будет, будет мем (осуждаю клод код)
![Мем](./meme.jpg)

