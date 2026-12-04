#!/usr/bin/env python3
"""TraceQL benchmark: runs a fixed query list against the e2e stack's reader and
reads each request's ClickHouse cost from system.query_log on every node."""
import hashlib, json, statistics, subprocess, sys, time, urllib.parse, urllib.request, base64

END = int(sys.argv[1]); OUT = sys.argv[2]
RUNS = int(sys.argv[3]) if len(sys.argv) > 3 else 5
BASE = "http://localhost:3102"
START = END - 86400
AUTH = "Basic " + base64.b64encode(b"a:b").decode()

Q = [
 ("search", "S1", "{}"),
 ("search", "S2", '{resource.service.name="frontend"}'),
 ("search", "S3", "{status=error}"),
 ("search", "S4", '{resource.service.name="frontend" && status=error}'),
 ("search", "S5", "{kind=server && duration>1s}"),
 ("search", "S6", "{span.http.status_code>=500}"),
 ("search", "S7", '{span.db.system="postgresql" && duration>100ms}'),
 ("metrics", "M1", "{} | rate()"),
 ("metrics", "M2", "{} | rate() by (resource.service.name)"),
 ("metrics", "M3", "{} | quantile_over_time(duration, 0.95)"),
 ("metrics", "M4", "{kind=server} | quantile_over_time(duration, 0.95) by (resource.service.name)"),
 ("metrics", "M5", "{status=error} | rate() by (resource.service.name)"),
 ("tags", "A1", None),
 ("tags", "A2", "{kind=client}"),
 ("values:span.http.url", "A3", None),
 ("values:span.http.url", "A4", "{kind=server}"),
 ("values:resource.service.name", "A5", None),
 ("values:span.db.operation", "A6", '{span.db.system="postgresql"}'),
]

def url(kind, q):
    p = {"start": START, "end": END}
    if q is not None: p["q"] = q
    if kind == "search": path = "/api/search"; p["limit"] = 20
    elif kind == "metrics": path = "/api/metrics/query_range"; p["step"] = "300s"
    elif kind == "tags": path = "/api/v2/search/tags"; p["scope"] = "all"
    else: path = "/api/v2/search/tag/%s/values" % kind.split(":", 1)[1]
    return BASE + path + "?" + urllib.parse.urlencode(p)

def ch(sql):
    return subprocess.run(["docker", "exec", "e2e.clickhouse", "clickhouse-client", "-q", sql],
                          capture_output=True, text=True, check=True).stdout

def flush():
    for n in ("e2e.clickhouse", "e2e.clickhouse2"):
        subprocess.run(["docker", "exec", n, "clickhouse-client", "-q", "SYSTEM FLUSH LOGS"], check=True, capture_output=True)

def results(kind, body):
    try: d = json.loads(body)
    except Exception: return None
    if kind == "search": return len(d.get("traces") or [])
    if kind == "metrics": return len(d.get("series") or [])
    if kind == "tags": return sum(len(s.get("tags") or []) for s in d.get("scopes") or [])
    return len(d.get("tagValues") or [])

def one(kind, q):
    t0 = time.time()
    req = urllib.request.Request(url(kind, q), headers={"Authorization": AUTH})
    status, body = 0, b""
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            status, body = r.status, r.read()
    except urllib.error.HTTPError as e:
        status, body = e.code, e.read()
    except Exception as e:
        status, body = -1, str(e).encode()
    t1 = time.time()
    time.sleep(0.5)
    flush()
    row = ch(f"""SELECT count(), countIf(type != 'QueryFinish'), sum(read_rows), sum(read_bytes), max(memory_usage)
      FROM clusterAllReplicas('test_cluster_two_shards', system.query_log)
      WHERE event_time_microseconds >= fromUnixTimestamp64Micro({int(t0*1e6)}) - INTERVAL 1 SECOND
        AND event_time_microseconds <= fromUnixTimestamp64Micro({int(t1*1e6)})
        AND type != 'QueryStart' AND user = 'qryn' AND query NOT ILIKE '%system.%'""").split()
    return dict(ms=(t1-t0)*1000, status=status, results=results(kind, body),
                body=hashlib.sha1(body).hexdigest()[:10], err=body[:300].decode("utf-8", "replace") if status != 200 else "",
                queries=int(row[0]), failed=int(row[1]), read_rows=int(row[2]), read_bytes=int(row[3]), mem=int(row[4]))

out = []
for kind, qid, q in Q:
    one(kind, q)  # warm-up, not counted
    runs = [one(kind, q) for _ in range(RUNS)]
    ok = [r for r in runs if r["status"] == 200]
    rec = dict(id=qid, kind=kind, q=q, runs=runs, ok=len(ok), n=len(runs),
               median_ms=statistics.median([r["ms"] for r in ok]) if ok else None,
               min_ms=min([r["ms"] for r in ok], default=None), max_ms=max([r["ms"] for r in ok], default=None),
               results=sorted({r["results"] for r in ok}), bodies=len({r["body"] for r in ok}),
               read_rows=statistics.median([r["read_rows"] for r in ok]) if ok else None,
               read_bytes=statistics.median([r["read_bytes"] for r in ok]) if ok else None,
               peak_mem=max([r["mem"] for r in runs], default=None), ch_failed=sum(r["failed"] for r in runs),
               errors=sorted({r["err"] for r in runs if r["err"]}))
    out.append(rec)
    print(f'{qid} ok={rec["ok"]}/{rec["n"]} median={rec["median_ms"] and round(rec["median_ms"])}ms results={rec["results"]} '
          f'read_rows={rec["read_rows"]} peak_mem_MB={rec["peak_mem"] and round(rec["peak_mem"]/2**20)} errors={rec["errors"][:1]}', flush=True)
json.dump(dict(end=END, start=START, runs=RUNS, results=out), open(OUT, "w"), indent=1)
