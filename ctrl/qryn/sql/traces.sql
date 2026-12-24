## These are comments
## The file for traces
## Queries are separated with ";" and one empty string
## APPEND ONLY!!!!!
## Templating tokens: see log.sql

CREATE TABLE IF NOT EXISTS {{.DB}}.tempo_traces {{.OnCluster}} (
    oid String DEFAULT '0',
    trace_id FixedString(16),
    span_id FixedString(8),
    parent_id String,
    name String,
    timestamp_ns Int64 CODEC(DoubleDelta),
    duration_ns Int64,
    service_name String,
    payload_type Int8,
    payload String
) Engine = {{.MergeTree}}() ORDER BY (oid, trace_id, timestamp_ns)
PARTITION BY (oid, toDate(FROM_UNIXTIME(intDiv(timestamp_ns, 1000000000)))) {{.CREATE_SETTINGS}};

CREATE TABLE IF NOT EXISTS {{.DB}}.tempo_traces_attrs_gin {{.OnCluster}} (
    oid String,
    date Date,
    key String,
    val String,
    trace_id FixedString(16),
    span_id FixedString(8),
    timestamp_ns Int64,
    duration Int64
) Engine = {{.ReplacingMergeTree}}()
PARTITION BY date
ORDER BY (oid, date, key, val, timestamp_ns, trace_id, span_id) {{.CREATE_SETTINGS}};

CREATE TABLE IF NOT EXISTS {{.DB}}.tempo_traces_kv {{.OnCluster}} (
    oid String,
    date Date,
    key String,
    val_id UInt64,
    val String
) Engine = {{.ReplacingMergeTree}}()
PARTITION BY (oid, date)
ORDER BY (oid, date, key, val_id) {{.CREATE_SETTINGS}};

CREATE MATERIALIZED VIEW IF NOT EXISTS {{.DB}}.tempo_traces_kv_mv {{.OnCluster}} TO tempo_traces_kv AS
SELECT
    oid,
    date,
    key,
    cityHash64(val) % 10000 as val_id,
    val
FROM tempo_traces_attrs_gin;

CREATE TABLE IF NOT EXISTS {{.DB}}.traces_input {{.OnCluster}} (
    oid String DEFAULT '0',
    trace_id String,
    span_id String,
    parent_id String,
    name String,
    timestamp_ns Int64 CODEC(DoubleDelta),
    duration_ns Int64,
    service_name String,
    payload_type Int8,
    payload String,
    tags Array(Tuple(String, String))
) Engine=Null;

CREATE MATERIALIZED VIEW IF NOT EXISTS {{.DB}}.traces_input_traces_mv {{.OnCluster}} TO tempo_traces AS
SELECT  oid,
    unhex(trace_id)::FixedString(16) as trace_id,
    unhex(span_id)::FixedString(8) as span_id,
    unhex(parent_id) as parent_id,
    name,
    timestamp_ns,
    duration_ns,
    service_name,
    payload_type,
    payload
FROM traces_input;

CREATE MATERIALIZED VIEW IF NOT EXISTS {{.DB}}.traces_input_tags_mv {{.OnCluster}} TO tempo_traces_attrs_gin AS
SELECT  oid,
    toDate(intDiv(timestamp_ns, 1000000000)) as date,
    tags.1 as key, 
    tags.2 as val,
    unhex(trace_id)::FixedString(16) as trace_id, 
    unhex(span_id)::FixedString(8) as span_id, 
    timestamp_ns,      
    duration_ns as duration
FROM traces_input ARRAY JOIN tags;

INSERT INTO {{.DB}}.settings (fingerprint, type, name, value, inserted_at)
VALUES (cityHash64('tempo_traces_v1'), 'update', 'tempo_traces_v2', toString(toUnixTimestamp(NOW())), NOW());

## Compression codecs. Applied via MODIFY COLUMN so only new parts are affected;
## old parts stay readable and converge on merges.
## span_id is left on LZ4: random 8-byte IDs do not compress.
ALTER TABLE {{.DB}}.tempo_traces {{.OnCluster}}
    MODIFY COLUMN trace_id FixedString(16) CODEC(ZSTD(1)),
    MODIFY COLUMN parent_id String CODEC(ZSTD(1)),
    MODIFY COLUMN name String CODEC(ZSTD(1)),
    MODIFY COLUMN timestamp_ns Int64 CODEC(Delta(8), ZSTD(1)),
    MODIFY COLUMN duration_ns Int64 CODEC(ZSTD(1)),
    MODIFY COLUMN service_name String CODEC(ZSTD(1)),
    MODIFY COLUMN payload String CODEC(ZSTD(1));

ALTER TABLE {{.DB}}.tempo_traces_attrs_gin {{.OnCluster}}
    MODIFY COLUMN key String CODEC(ZSTD(1)),
    MODIFY COLUMN val String CODEC(ZSTD(1)),
    MODIFY COLUMN trace_id FixedString(16) CODEC(ZSTD(1)),
    MODIFY COLUMN timestamp_ns Int64 CODEC(Delta(8), ZSTD(1)),
    MODIFY COLUMN duration Int64 CODEC(ZSTD(1));

ALTER TABLE {{.DB}}.tempo_traces_kv {{.OnCluster}}
    MODIFY COLUMN key String CODEC(ZSTD(1)),
    MODIFY COLUMN val String CODEC(ZSTD(1));

## Nested-set numbering of each trace's spans; the newest version of a span wins.
## date is the span's start date.
CREATE TABLE IF NOT EXISTS {{.DB}}.tempo_traces_nested_set {{.OnCluster}} (
    trace_id FixedString(16),
    span_id FixedString(8),
    date Date,
    left Int32,
    right Int32,
    parent Int32,
    version UInt64
) Engine = {{.ReplacingMergeTree}}(version)
PARTITION BY date
ORDER BY (trace_id, span_id) {{.CREATE_SETTINGS}};

## The latest insert time of each trace's spans per minute.
CREATE TABLE IF NOT EXISTS {{.DB}}.tempo_traces_touched {{.OnCluster}} (
    trace_id FixedString(16),
    inserted_at DateTime64(3)
) Engine = {{.ReplacingMergeTree}}(inserted_at)
ORDER BY (toStartOfMinute(inserted_at), trace_id)
TTL toDateTime(inserted_at) + INTERVAL 1 DAY {{.CREATE_SETTINGS}};

CREATE MATERIALIZED VIEW IF NOT EXISTS {{.DB}}.tempo_traces_touched_mv {{.OnCluster}} TO {{.DB}}.tempo_traces_touched AS
SELECT trace_id, now64(3) AS inserted_at
FROM {{.DB}}.tempo_traces
GROUP BY trace_id;

## The newest numbering version (Unix ms) of each recently numbered trace per minute.
CREATE TABLE IF NOT EXISTS {{.DB}}.tempo_traces_numbered {{.OnCluster}} (
    trace_id FixedString(16),
    version UInt64
) Engine = {{.ReplacingMergeTree}}(version)
ORDER BY (intDiv(version, 60000), trace_id)
TTL toDateTime(intDiv(version, 1000)) + INTERVAL 1 DAY {{.CREATE_SETTINGS}};

CREATE MATERIALIZED VIEW IF NOT EXISTS {{.DB}}.tempo_traces_numbered_mv {{.OnCluster}} TO {{.DB}}.tempo_traces_numbered AS
SELECT trace_id, max(version) AS version
FROM {{.DB}}.tempo_traces_nested_set
GROUP BY trace_id;

## The trace ids each numbering pass numbers and their newest touch, plus one frontier row (zero trace id) per pass; local to each node.
CREATE TABLE IF NOT EXISTS {{.DB}}.tempo_traces_nested_set_batch {{.OnCluster}} (
    pass UUID,
    trace_id FixedString(16),
    touched DateTime64(3) DEFAULT 0,
    inserted_at DateTime DEFAULT now()
) Engine = MergeTree
ORDER BY (pass, trace_id)
TTL inserted_at + INTERVAL 1 HOUR {{.CREATE_SETTINGS}};

## The numberer's lease: in the highest term, the latest renewer leads, or before any renewal the earliest claim, while the term's latest expires_at is ahead.
## cursor is the touch time the holder's next pass scans from; 0 when unknown.
CREATE TABLE IF NOT EXISTS {{.DB}}.tempo_traces_nested_set_lease {{.OnCluster}} (
    term UInt64,
    holder String,
    claim Bool,
    expires_at DateTime64(3),
    cursor DateTime64(3) DEFAULT 0
) Engine = {{.MergeTree}}
ORDER BY term
TTL toDateTime(expires_at) + INTERVAL 1 DAY
SETTINGS non_replicated_deduplication_window = 100{{.MORE_CREATE_SETTINGS}};

## The edges of each numbering pass's batch: one row per span id, placed by its earliest copy; local to each node.
CREATE TABLE IF NOT EXISTS {{.DB}}.tempo_traces_nested_set_edges {{.OnCluster}} (
    pass UUID,
    trace_id FixedString(16),
    span_id FixedString(8),
    parent FixedString(8),
    ts Int64,
    inserted_at DateTime DEFAULT now()
) Engine = MergeTree
ORDER BY (pass, trace_id, span_id)
TTL inserted_at + INTERVAL 1 HOUR {{.CREATE_SETTINGS}};

ALTER TABLE {{.DB}}.traces_input_tags_mv {{.OnCluster}} MODIFY QUERY
SELECT  oid,
    toDate(toDateTime(intDiv(timestamp_ns, 1000000000), 'UTC')) as date,
    tags.1 as key,
    tags.2 as val,
    unhex(trace_id)::FixedString(16) as trace_id,
    unhex(span_id)::FixedString(8) as span_id,
    timestamp_ns,
    duration_ns as duration
FROM traces_input ARRAY JOIN tags;
