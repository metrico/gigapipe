-- Statement 2 of a pass: the edges of the batch's traces, one row per span id, placed by its earliest copy.
-- Tokens: {DB} table prefix, {PASS} pass id, {ZERO} the frontier row's trace id, {TRACES} the spans read:
-- this node's tempo_traces, or on a cluster every shard's, so that a trace whose spans are on several shards
-- is numbered whole; {IN} the IN of the batch, GLOBAL on a cluster so that every shard reads this node's batch.
SELECT {PASS} AS pass, trace_id, span_id,
       argMin(toFixedString(substring(parent_id, 1, 8), 8), timestamp_ns) AS parent,
       min(timestamp_ns) AS ts
FROM {DB}{TRACES}
WHERE trace_id {IN} (SELECT trace_id FROM {DB}tempo_traces_nested_set_batch WHERE pass = {PASS} AND trace_id != {ZERO})
GROUP BY trace_id, span_id
