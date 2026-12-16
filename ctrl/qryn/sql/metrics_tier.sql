WITH
  {{.Stale}} AS stale,
  {{.PrevStale}} AS prev_stale,
  toStartOfInterval(timestamp - INTERVAL 1 MILLISECOND, INTERVAL {{.Width}}) + INTERVAL {{.Width}} AS bucket_end,
  prev_timestamp < timestamp
    AND toStartOfInterval(prev_timestamp - INTERVAL 1 MILLISECOND, INTERVAL {{.Width}}) + INTERVAL {{.Width}} = bucket_end
    AND NOT stale AND NOT prev_stale AS paired
SELECT
  fingerprint,
  toDateTime64(bucket_end, 3) AS bucket,
  {{.Columns}}
FROM {{.Input}}
WHERE aggregate
GROUP BY fingerprint, bucket
