CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

-- Сырые данные
CREATE TABLE staging.telangana_raw
(
    district Nullable(String),
    mandal Nullable(String),
    event_time Nullable(String),
    rain_mm Nullable(String),
    temp_min_c Nullable(String),
    temp_max_c Nullable(String),
    humidity_min_pct Nullable(String),
    humidity_max_pct Nullable(String),
    wind_min_kmph Nullable(String),
    wind_max_kmph Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

-- Очищенные данные
CREATE TABLE storage.telangana_clean
(
    district LowCardinality(String),
    mandal LowCardinality(String),
    event_time DateTime('Europe/Moscow'),
    rain_mm Float64,
    temp_min_c Float64,
    temp_max_c Float64,
    humidity_min_pct Float64,
    humidity_max_pct Float64,
    wind_min_kmph Float64,
    wind_max_kmph Float64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3),
    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX record_inserted_at_minmax record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX idx_rain rain_mm TYPE minmax GRANULARITY 1,
    PROJECTION p_weather_by_day
    (
        SELECT
            toDate(event_time) AS day,
            district,
            count() AS events,
            avg(rain_mm) AS avg_rain
        GROUP BY day, district
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (district, mandal, event_time);

-- Отбракованные записи
CREATE TABLE staging.telangana_errors
(
    district Nullable(String),
    mandal Nullable(String),
    event_time Nullable(String),
    rain_mm Nullable(String),
    temp_min_c Nullable(String),
    temp_max_c Nullable(String),
    humidity_min_pct Nullable(String),
    humidity_max_pct Nullable(String),
    wind_min_kmph Nullable(String),
    wind_max_kmph Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3),
    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY record_inserted_at;

-- Суточные осадки по районам
CREATE TABLE data_marts.telangana_mart
(
    day Date,
    district LowCardinality(String),
    events_cnt AggregateFunction(count),
    rain_sum AggregateFunction(sum, Float64),
    rain_avg AggregateFunction(avg, Float64),
    rain_min AggregateFunction(min, Float64),
    rain_max AggregateFunction(max, Float64),
    rain_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (district, day);

CREATE MATERIALIZED VIEW data_marts.mv_telangana_mart
TO data_marts.telangana_mart
(
    day Date,
    district LowCardinality(String),
    events_cnt AggregateFunction(count),
    rain_sum AggregateFunction(sum, Float64),
    rain_avg AggregateFunction(avg, Float64),
    rain_min AggregateFunction(min, Float64),
    rain_max AggregateFunction(max, Float64),
    rain_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
AS
SELECT
    toDate(event_time) AS day,
    district,
    countState() AS events_cnt,
    sumState(rain_mm) AS rain_sum,
    avgState(rain_mm) AS rain_avg,
    minState(rain_mm) AS rain_min,
    maxState(rain_mm) AS rain_max,
    quantileTDigestState(0.95)(rain_mm) AS rain_p95
FROM storage.telangana_clean
GROUP BY day, district;

CREATE VIEW data_marts.telangana_report
(
    day Date,
    district LowCardinality(String),
    events UInt64,
    rain_mm_sum Float64,
    rain_mm_avg Float64,
    rain_mm_min Float64,
    rain_mm_max Float64,
    rain_mm_p95 Float32
)
AS
SELECT
    day,
    district,
    countMerge(events_cnt) AS events,
    sumMerge(rain_sum) AS rain_mm_sum,
    avgMerge(rain_avg) AS rain_mm_avg,
    minMerge(rain_min) AS rain_mm_min,
    maxMerge(rain_max) AS rain_mm_max,
    quantileTDigestMerge(0.95)(rain_p95) AS rain_mm_p95
FROM data_marts.telangana_mart
GROUP BY day, district;

-- Корректные записи
CREATE VIEW staging.telangana_valid_view
(
    district LowCardinality(String),
    mandal LowCardinality(String),
    event_time DateTime('Europe/Moscow'),
    rain_mm Float64,
    temp_min_c Float64,
    temp_max_c Float64,
    humidity_min_pct Float64,
    humidity_max_pct Float64,
    wind_min_kmph Float64,
    wind_max_kmph Float64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH
  {inserted_at_start:DateTime64(3, 'Europe/Moscow')} as inserted_start,
  {inserted_at_end:DateTime64(3, 'Europe/Moscow')} as inserted_end,
q0 as (
  select * from staging.telangana_raw
  where 1=1
    and record_inserted_at > inserted_start
    and record_inserted_at <= inserted_end
)
SELECT
    toLowCardinality(assumeNotNull(yt.district)) AS district,
    toLowCardinality(assumeNotNull(yt.mandal)) AS mandal,
    assumeNotNull(toDateTimeOrNull(yt.event_time, 'Europe/Moscow')) AS event_time,
    assumeNotNull(toFloat64OrNull(yt.rain_mm)) AS rain_mm,
    assumeNotNull(toFloat64OrNull(yt.temp_min_c)) AS temp_min_c,
    assumeNotNull(toFloat64OrNull(yt.temp_max_c)) AS temp_max_c,
    assumeNotNull(toFloat64OrNull(yt.humidity_min_pct)) AS humidity_min_pct,
    assumeNotNull(toFloat64OrNull(yt.humidity_max_pct)) AS humidity_max_pct,
    assumeNotNull(toFloat64OrNull(yt.wind_min_kmph)) AS wind_min_kmph,
    assumeNotNull(toFloat64OrNull(yt.wind_max_kmph)) AS wind_max_kmph,
    yt.record_inserted_at AS raw_record_inserted_at
FROM q0 yt
WHERE 1=1
    AND NOT (
        yt._error IS NOT NULL
        OR empty(trimBoth(ifNull(yt.district, '')))
        OR empty(trimBoth(ifNull(yt.mandal, '')))
        OR toDateTimeOrNull(yt.event_time, 'Europe/Moscow') IS NULL
        OR toString(toDateTimeOrNull(yt.event_time, 'Europe/Moscow')) != yt.event_time
        OR NOT isFinite(ifNull(toFloat64OrNull(yt.rain_mm), nan))
        OR NOT isFinite(ifNull(toFloat64OrNull(yt.temp_min_c), nan))
        OR NOT isFinite(ifNull(toFloat64OrNull(yt.temp_max_c), nan))
        OR NOT isFinite(ifNull(toFloat64OrNull(yt.humidity_min_pct), nan))
        OR NOT isFinite(ifNull(toFloat64OrNull(yt.humidity_max_pct), nan))
        OR NOT isFinite(ifNull(toFloat64OrNull(yt.wind_min_kmph), nan))
        OR NOT isFinite(ifNull(toFloat64OrNull(yt.wind_max_kmph), nan))
        OR toFloat64OrNull(yt.rain_mm) < 0
        OR toFloat64OrNull(yt.temp_min_c) > toFloat64OrNull(yt.temp_max_c)
        OR toFloat64OrNull(yt.humidity_min_pct) NOT BETWEEN 0 AND 100
        OR toFloat64OrNull(yt.humidity_max_pct) NOT BETWEEN 0 AND 100
        OR toFloat64OrNull(yt.humidity_min_pct) > toFloat64OrNull(yt.humidity_max_pct)
        OR toFloat64OrNull(yt.wind_min_kmph) < 0
        OR toFloat64OrNull(yt.wind_max_kmph) < 0
        OR toFloat64OrNull(yt.wind_min_kmph) > toFloat64OrNull(yt.wind_max_kmph)
    );

-- Причины отбраковки
CREATE VIEW staging.telangana_errors_view
(
    district Nullable(String),
    mandal Nullable(String),
    event_time Nullable(String),
    rain_mm Nullable(String),
    temp_min_c Nullable(String),
    temp_max_c Nullable(String),
    humidity_min_pct Nullable(String),
    humidity_max_pct Nullable(String),
    wind_min_kmph Nullable(String),
    wind_max_kmph Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason String
)
AS
WITH
  {inserted_at_start:DateTime64(3, 'Europe/Moscow')} as inserted_start,
  {inserted_at_end:DateTime64(3, 'Europe/Moscow')} as inserted_end,
q0 as (
  select * from staging.telangana_raw
  where 1=1
    and record_inserted_at > inserted_start
    and record_inserted_at <= inserted_end
)
SELECT
    district,
    mandal,
    event_time,
    rain_mm,
    temp_min_c,
    temp_max_c,
    humidity_min_pct,
    humidity_max_pct,
    wind_min_kmph,
    wind_max_kmph,
    _message_timestamp,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message,
    record_inserted_at AS raw_record_inserted_at,
    multiIf(
        yt._error IS NOT NULL, 'kafka_json_parse_error',
        empty(trimBoth(ifNull(yt.district, ''))), 'missing_district',
        empty(trimBoth(ifNull(yt.mandal, ''))), 'missing_mandal',
        toDateTimeOrNull(yt.event_time, 'Europe/Moscow') IS NULL, 'invalid_event_time',
        toString(toDateTimeOrNull(yt.event_time, 'Europe/Moscow')) != yt.event_time, 'invalid_event_time',
        NOT isFinite(ifNull(toFloat64OrNull(yt.rain_mm), nan)), 'invalid_measurement',
        NOT isFinite(ifNull(toFloat64OrNull(yt.temp_min_c), nan)), 'invalid_measurement',
        NOT isFinite(ifNull(toFloat64OrNull(yt.temp_max_c), nan)), 'invalid_measurement',
        NOT isFinite(ifNull(toFloat64OrNull(yt.humidity_min_pct), nan)), 'invalid_measurement',
        NOT isFinite(ifNull(toFloat64OrNull(yt.humidity_max_pct), nan)), 'invalid_measurement',
        NOT isFinite(ifNull(toFloat64OrNull(yt.wind_min_kmph), nan)), 'invalid_measurement',
        NOT isFinite(ifNull(toFloat64OrNull(yt.wind_max_kmph), nan)), 'invalid_measurement',
        toFloat64OrNull(yt.rain_mm) < 0, 'negative_rain',
        toFloat64OrNull(yt.temp_min_c) > toFloat64OrNull(yt.temp_max_c), 'temperature_order',
        toFloat64OrNull(yt.humidity_min_pct) NOT BETWEEN 0 AND 100, 'humidity_range',
        toFloat64OrNull(yt.humidity_max_pct) NOT BETWEEN 0 AND 100, 'humidity_range',
        toFloat64OrNull(yt.humidity_min_pct) > toFloat64OrNull(yt.humidity_max_pct), 'humidity_order',
        toFloat64OrNull(yt.wind_min_kmph) < 0, 'negative_wind',
        toFloat64OrNull(yt.wind_max_kmph) < 0, 'negative_wind',
        toFloat64OrNull(yt.wind_min_kmph) > toFloat64OrNull(yt.wind_max_kmph), 'wind_order',
        'unknown'
    ) AS error_reason
FROM q0 yt
WHERE
    yt._error IS NOT NULL
    OR empty(trimBoth(ifNull(yt.district, '')))
    OR empty(trimBoth(ifNull(yt.mandal, '')))
    OR toDateTimeOrNull(yt.event_time, 'Europe/Moscow') IS NULL
    OR toString(toDateTimeOrNull(yt.event_time, 'Europe/Moscow')) != yt.event_time
    OR NOT isFinite(ifNull(toFloat64OrNull(yt.rain_mm), nan))
    OR NOT isFinite(ifNull(toFloat64OrNull(yt.temp_min_c), nan))
    OR NOT isFinite(ifNull(toFloat64OrNull(yt.temp_max_c), nan))
    OR NOT isFinite(ifNull(toFloat64OrNull(yt.humidity_min_pct), nan))
    OR NOT isFinite(ifNull(toFloat64OrNull(yt.humidity_max_pct), nan))
    OR NOT isFinite(ifNull(toFloat64OrNull(yt.wind_min_kmph), nan))
    OR NOT isFinite(ifNull(toFloat64OrNull(yt.wind_max_kmph), nan))
    OR toFloat64OrNull(yt.rain_mm) < 0
    OR toFloat64OrNull(yt.temp_min_c) > toFloat64OrNull(yt.temp_max_c)
    OR toFloat64OrNull(yt.humidity_min_pct) NOT BETWEEN 0 AND 100
    OR toFloat64OrNull(yt.humidity_max_pct) NOT BETWEEN 0 AND 100
    OR toFloat64OrNull(yt.humidity_min_pct) > toFloat64OrNull(yt.humidity_max_pct)
    OR toFloat64OrNull(yt.wind_min_kmph) < 0
    OR toFloat64OrNull(yt.wind_max_kmph) < 0
    OR toFloat64OrNull(yt.wind_min_kmph) > toFloat64OrNull(yt.wind_max_kmph);

-- Чтение сообщений из Kafka
CREATE TABLE staging.telangana_queue
(
    district Nullable(String),
    mandal Nullable(String),
    event_time Nullable(String),
    rain_mm Nullable(String),
    temp_min_c Nullable(String),
    temp_max_c Nullable(String),
    humidity_min_pct Nullable(String),
    humidity_max_pct Nullable(String),
    wind_min_kmph Nullable(String),
    wind_max_kmph Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'telangana_stream',
    kafka_group_name = 'clickhouse_telangana_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 10000,
    kafka_max_block_size = 100000;

CREATE MATERIALIZED VIEW staging.mv_telangana_kafka TO staging.telangana_raw
(
    district Nullable(String),
    mandal Nullable(String),
    event_time Nullable(String),
    rain_mm Nullable(String),
    temp_min_c Nullable(String),
    temp_max_c Nullable(String),
    humidity_min_pct Nullable(String),
    humidity_max_pct Nullable(String),
    wind_min_kmph Nullable(String),
    wind_max_kmph Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
AS
SELECT
    district,
    mandal,
    event_time,
    rain_mm,
    temp_min_c,
    temp_max_c,
    humidity_min_pct,
    humidity_max_pct,
    wind_min_kmph,
    wind_max_kmph,
    toTimeZone(_timestamp_ms, 'Europe/Moscow') AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    nullIf(_error, '') AS _error,
    nullIf(_raw_message, '') AS _raw_message
FROM staging.telangana_queue;
