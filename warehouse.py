"""Repeatable layer build, validation, and local latency experiment."""
import argparse
import csv
import datetime as dt
import fcntl
import json
import math
import os
import platform
import re
import statistics
import time
import uuid
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, build_opener, ProxyHandler, urlopen

from minio import Minio
from minio.error import S3Error

from source import MANIFEST, elapsed, prepare, write_json

ROOT = Path(os.environ.get("WAREHOUSE_PATH", "state"))
MODE = os.environ.get("YAMBA_MODE", "smoke")
RESULTS = ROOT / "results"
PIPELINE_VERSION = "spark-core-v1"
WORKLOADS = ("events_by_type", "daily_mix", "organic_listens")
DB = "yambda"
BUCKET = "yambda50m"
HOST = os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:18123")
S3 = os.environ.get("MINIO_ENDPOINT", "127.0.0.1:19000")
OPENER = build_opener(ProxyHandler({}))
RAW_LAYOUT = ("uid Nullable(UInt32), item_id Nullable(UInt32), timestamp Nullable(UInt32), "
              "is_organic Nullable(UInt8), event_type Nullable(String), "
              "played_ratio_pct Nullable(UInt16), track_length_seconds Nullable(UInt32)")
STATS = """count() AS rows,
 countIf(uid IS NULL OR item_id IS NULL OR timestamp IS NULL OR is_organic IS NULL OR event_type IS NULL) AS null_keys,
 countIf(is_organic NOT IN (0, 1)) AS invalid_organic,
 countIf(event_type NOT IN ('listen','like','dislike','unlike','undislike')) AS invalid_event,
 countIf(event_type != 'listen' AND (played_ratio_pct IS NOT NULL OR track_length_seconds IS NOT NULL)) AS explicit_with_playback,
 countIf(event_type = 'listen' AND (played_ratio_pct IS NULL OR track_length_seconds IS NULL)) AS listen_missing_playback,
 countIf(played_ratio_pct > 100) AS over_100_pct,
 countIf(timestamp % 5 != 0) AS timestamp_not_multiple_of_5,
 min(timestamp) AS min_relative_second, max(timestamp) AS max_relative_second,
 sum(cityHash64(toUInt32(ifNull(uid,0)),toUInt32(ifNull(item_id,0)),toUInt32(ifNull(timestamp,0)),
     toUInt8(ifNull(is_organic,255)),toString(ifNull(event_type,'')),
     toInt64(ifNull(played_ratio_pct,-1)),toInt64(ifNull(track_length_seconds,-1)))) AS signature"""
CH_SETTINGS = {
    "max_threads": 2, "max_insert_threads": 1, "max_memory_usage": 1500_000_000,
    "max_bytes_before_external_group_by": 500_000_000,
    "max_execution_time": 1200, "use_query_cache": 0, "log_queries": 0,
    "output_format_json_quote_64bit_integers": 0,
}
DASH_SETTINGS = {**CH_SETTINGS, "max_threads": 1, "max_execution_time": 12}


def secrets():
    key = os.environ.get("MINIO_ROOT_USER", "research-s3")
    password = os.environ["MINIO_ROOT_PASSWORD"]
    if not re.fullmatch(r"[a-zA-Z0-9-]+", key) or not re.fullmatch("[a-f0-9]{48}", password):
        raise ValueError("Invalid generated S3 credentials")
    return key, password


def ch(sql, rows=False, settings=None):
    if rows:
        sql += " FORMAT JSON"
    from urllib.parse import urlencode
    url = HOST + "/?" + urlencode(settings or CH_SETTINGS)
    request = Request(url, data=sql.encode(), headers={
        "X-ClickHouse-User": os.environ.get("CLICKHOUSE_USER", "research"),
        "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"],
    })
    try:
        with OPENER.open(request, timeout=1250) as response:
            data = response.read()
    except HTTPError as exc:
        # Never echo S3 credentials embedded in ClickHouse errors or request URLs.
        raw = exc.read(2000).decode(errors="replace")
        for value in (os.environ.get("MINIO_ROOT_PASSWORD"), os.environ.get("CLICKHOUSE_PASSWORD")):
            if value:
                raw = raw.replace(value, "[REDACTED]")
        raise RuntimeError(f"ClickHouse {exc.code}: {raw}") from None
    return json.loads(data) if rows else data


def wait():
    for _ in range(90):
        try:
            ch("SELECT 1")
            with OPENER.open("http://" + S3 + "/minio/health/ready", timeout=3) as r:
                if r.status == 200:
                    return
        except (OSError, RuntimeError):
            time.sleep(2)
    raise RuntimeError("ClickHouse/MinIO readiness timeout; inspect only this project's services")


def physical(suffix):
    if not re.fullmatch(r"(?:smoke|full)_[a-f0-9]{12}(?:_[a-f0-9]{32})?", suffix):
        raise ValueError("Unsupported table suffix")
    return f"{DB}.events_{suffix}", f"{DB}.daily_{suffix}"


def raw_table(key):
    if not re.fullmatch(r"[a-f0-9]{40}/(?:smoke|full)/[a-f0-9]{64}\.parquet", key) or not re.fullmatch(r"[a-zA-Z0-9.-]+:[0-9]+", S3):
        raise ValueError("Unsafe object or endpoint identifier")
    user, password = secrets()
    return f"s3('http://{S3}/{BUCKET}/{key}', '{user}', '{password}', 'Parquet', '{RAW_LAYOUT}')"


def fingerprint(store):
    return ch(f"SELECT {STATS} FROM {store}", rows=True)["data"][0]


def validate(s, expected):
    if not expected or expected != s["rows"]:
        raise ValueError(f"Parquet footer {expected} vs read {s['rows']} rows")
    for key in ("null_keys", "invalid_organic", "invalid_event", "explicit_with_playback", "timestamp_not_multiple_of_5"):
        if s[key] != 0:
            raise ValueError(f"Constraint violation: {key}={s[key]}")


def load(require_skip=False):
    begin = time.perf_counter()
    path, source, prepare_s, cached = prepare(MODE, ROOT / "cache")
    wait()
    key = f"{source['revision']}/{MODE}/{source['object_sha256']}.parquet"
    raw = raw_table(key)
    manifest_path = RESULTS / (MODE + "-load.json")
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else None
    access, secret = secrets()
    client = Minio(S3, access_key=access, secret_key=secret, secure=False, region="us-east-1")
    if (manifest and manifest.get("pipeline") == PIPELINE_VERSION and manifest.get("object_key") == key
            and manifest["source"]["object_sha256"] == source["object_sha256"]):
        suffix = manifest["suffix"]
        core, mart = physical(suffix)
        obj = client.stat_object(BUCKET, key)
        src = fingerprint(raw)
        validate(src, source["rows"])
        if (obj.size != source["bytes"] or obj.metadata.get("X-Amz-Meta-Sha256") != source["object_sha256"]
                or src != manifest["validated"]):
            raise ValueError("Raw object differs from verified generation on retry")
        reconcile(src, raw, core, mart)
        # Check the public read path too; never claim a missing or stale view is ready.
        expected = query_expr(mart, "mart", "daily_mix")
        public = query_expr(f"{DB}.mart_{MODE}", "mart", "daily_mix")
        if ch(expected, True)["data"] != ch(public, True)["data"]:
            raise ValueError("Published Mart differs from verified generation")
        retry = {"mode": MODE, "action": "skip_verified_existing", "rows": src["rows"],
                 "scope": suffix, "duration_s": elapsed(begin), "timestamp_utc": dt.datetime.now(dt.UTC).isoformat()}
        write_json(RESULTS / (MODE + "-retry.json"), retry)
        print(json.dumps(retry))
        return
    if require_skip:
        raise ValueError("Repeat verification expected to skip but no committed generation exists")
    ch(f"CREATE DATABASE IF NOT EXISTS {DB}")
    t = time.perf_counter()
    if not client.bucket_exists(BUCKET):
        client.make_bucket(BUCKET)
    uploaded = False
    try:
        obj = client.stat_object(BUCKET, key)
        if obj.size != source["bytes"] or obj.metadata.get("X-Amz-Meta-Sha256") != source["object_sha256"]:
            raise ValueError("Raw object with matching key doesn't match bytes or SHA metadata")
    except S3Error as exc:
        if exc.code not in ("NoSuchKey", "NotFound"):
            raise
        client.fput_object(BUCKET, key, str(path), metadata={"sha256": source["object_sha256"]},
                           content_type="application/vnd.apache.parquet", num_parallel_uploads=1)
        uploaded = True
        if client.stat_object(BUCKET, key).size != source["bytes"]:
            raise ValueError("Uploaded object size mismatch")
    upload_s = elapsed(t)
    # Never drop a table used by a reader, even if a previous attempt lost its manifest.
    suffix = f"{MODE}_{source['object_sha256'][:12]}_{uuid.uuid4().hex}"
    core, mart = physical(suffix)
    from spark_ingest import load_core
    spark_details = {}
    def populate_core(dest):
        spark_details.update(load_core(client, BUCKET, key, source, dest, ROOT) or {})
    try:
        src, counts, build_seconds = build_tables(raw, core, mart, source, populate_core)
    except Exception:
        # Names are private to this attempt and have never been published.
        ch(f"DROP TABLE IF EXISTS {mart} SYNC")
        ch(f"DROP TABLE IF EXISTS {core} SYNC")
        raise
    publish_mart(mart)
    outcome = {"pipeline": PIPELINE_VERSION, "spark": spark_details, "mode": MODE, "suffix": suffix, "object_key": key, "source": source, "validated": src,
               "counts": counts, "seconds": {"prepare": prepare_s, "raw_upload": upload_s, **build_seconds, "total": elapsed(begin)},
               "fresh_download": not cached, "object_uploaded": uploaded, "timestamp_utc": dt.datetime.now(dt.UTC).isoformat()}
    write_json(manifest_path, outcome)
    print(json.dumps({"mode": MODE, "rows": source["rows"], "seconds": outcome["seconds"], "scope": suffix}))


def publish_mart(mart):
    # Readers need SELECT on this view only, never on detailed events.
    ch(f"""CREATE OR REPLACE VIEW {DB}.mart_{MODE} DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
        SELECT '{MODE}' AS run_mode,relative_day,event_type,is_organic,events FROM {mart}""")


def reconcile(src, raw, core, mart):
    dst = fingerprint(f"(SELECT *,relative_second AS timestamp FROM {core})")
    if src != dst:
        raise ValueError("Core row count, signature or quality counters differ from Raw")
    # Comparing each day's complete distribution catches swaps a global total misses.
    # No GROUP BY in the Mart probe: two rows for one cell are an error too.
    daily = ch(query_expr(raw, "raw", "daily_mix"), True)["data"]
    actual = ch(f"SELECT relative_day AS d,event_type,is_organic,events AS n FROM {mart} "
                "ORDER BY d,event_type,is_organic", True)["data"]
    if actual != daily or sum(r["n"] for r in actual) != src["rows"]:
        raise ValueError("Mart daily cells differ from Raw")
    return ch(f"SELECT event_type,is_organic,sum(events) AS events FROM {mart} "
              "GROUP BY event_type,is_organic ORDER BY event_type,is_organic", True)["data"]


def build_tables(raw, core, mart, source, populate_core=None):
    t = time.perf_counter()
    src = fingerprint(raw)
    validate(src, source["rows"])
    scan_s = elapsed(t)
    if MODE == "full" and (source["rows"] != MANIFEST["rows"] or source["object_sha256"] != MANIFEST["sha256"]):
        raise ValueError("Full run must match the official pinned Yambda-50M")
    if populate_core is None:
        # Historical local-file experiment only: never fall back to bypassing Spark for MinIO.
        if not raw.startswith("file("):
            raise ValueError("Missing Spark Core loader")
        ch(f"DROP TABLE IF EXISTS {mart} SYNC")
        ch(f"DROP TABLE IF EXISTS {core} SYNC")
    ch(f"""CREATE TABLE {core} (
        uid UInt32 CODEC(Delta, ZSTD(1)), item_id UInt32 CODEC(ZSTD(1)),
        relative_second UInt32 CODEC(Delta, ZSTD(1)),
        relative_day UInt16 MATERIALIZED toUInt16(intDiv(relative_second,86400)),
        is_organic UInt8 CODEC(ZSTD(1)),
        event_type LowCardinality(String) CODEC(ZSTD(1)),
        played_ratio_pct Nullable(UInt16) CODEC(ZSTD(1)),
        track_length_seconds Nullable(UInt32) CODEC(ZSTD(1))
    ) ENGINE=MergeTree ORDER BY (uid, relative_second, item_id, event_type)""")
    t = time.perf_counter()
    if populate_core is not None:
        populate_core(core)
    else:
        ch(f"""INSERT INTO {core} (uid,item_id,relative_second,is_organic,event_type,played_ratio_pct,track_length_seconds)
       SELECT assumeNotNull(uid),assumeNotNull(item_id),assumeNotNull(timestamp),assumeNotNull(is_organic),
       assumeNotNull(event_type),played_ratio_pct,track_length_seconds FROM {raw}""")
    core_s = elapsed(t)
    ch(f"""CREATE TABLE {mart} (
        relative_day UInt16, event_type LowCardinality(String), is_organic UInt8, events UInt64
    ) ENGINE=MergeTree ORDER BY (relative_day, event_type, is_organic)""")
    t = time.perf_counter()
    ch(f"""INSERT INTO {mart}
        SELECT relative_day,event_type,is_organic,count() AS events FROM {core}
        GROUP BY relative_day,event_type,is_organic""")
    mart_s = elapsed(t)
    t = time.perf_counter()
    counts = reconcile(src, raw, core, mart)
    return src, counts, {"raw_validation": scan_s, "core_insert": core_s, "mart_insert": mart_s, "reconcile": elapsed(t)}


def query_expr(store, layer, name):
    sum_expr = "sum(events)" if layer == "mart" else "count()"
    day = "intDiv(timestamp,86400)" if layer == "raw" else "relative_day"
    if name == "events_by_type":
        return f"SELECT event_type, {sum_expr} AS n FROM {store} GROUP BY event_type ORDER BY event_type"
    if name == "daily_mix":
        return f"SELECT {day} AS d,event_type,is_organic,{sum_expr} AS n FROM {store} GROUP BY d,event_type,is_organic ORDER BY d,event_type,is_organic"
    if name == "organic_listens":
        return f"SELECT {day} AS d,{sum_expr} AS n FROM {store} WHERE event_type='listen' AND is_organic=1 GROUP BY d ORDER BY d"
    raise ValueError("Unknown workload")


def info():
    v = ch("SELECT version() AS version", True)["data"][0]["version"]
    cpu = Path("/proc/cpuinfo").read_text()
    m = re.search(r"^model name\s+:\s*(.+)", cpu, re.M)
    return {"clickhouse": v, "kernel": platform.release(), "architecture": platform.machine(),
            "cpu_model": m[1] if m else platform.processor(), "visible_cpus": os.cpu_count(),
            "query_max_threads": CH_SETTINGS["max_threads"], "environment": os.environ.get("RUN_LABEL", "compose-local"),
            "host_memory_total_kib": int(re.search(r"MemTotal:\s+(\d+)", Path("/proc/meminfo").read_text())[1])}


def percentile(values, p):
    s = sorted(values)
    return s[max(0, math.ceil(len(s) * p) - 1)]


def bench(repeat, local_file=None):
    setup = json.loads((RESULTS / (MODE + "-load.json")).read_text())
    core, mart = physical(setup["suffix"])
    layers = {"raw": local_file or raw_table(setup["object_key"]), "core": core, "mart": mart}
    sizes = ch(f"""SELECT table, sum(rows) AS rows, sum(bytes_on_disk) AS bytes,
                 sum(data_compressed_bytes) AS compressed_bytes FROM system.parts WHERE active
                 AND database='{DB}' AND table IN ('{core.split('.')[1]}','{mart.split('.')[1]}') GROUP BY table""", True)["data"]
    parts = {k: next(r for r in sizes if r["table"] == t.split(".")[1]) for k,t in (("core",core),("mart",mart))}
    parts["raw"] = {k: setup["source"][k] for k in ("bytes", "rows")}
    parts["raw"]["medium"] = "local Parquet file (no S3)" if local_file else "MinIO S3 Parquet"
    records = []
    queries = WORKLOADS
    expected = {}
    for q in queries:
        for i in range(repeat + 2):
            order = tuple(layers)
            order = order[i % 3:] + order[:i % 3]
            for k in order:
                t = time.perf_counter()
                response = ch(query_expr(layers[k], k, q), True)
                client_ms = round((time.perf_counter() - t) * 1000, 3)
                current = response["data"]
                canonical = expected.setdefault(q, current)
                if canonical != current:
                    raise ValueError(f"Results differ across layers for {q} at {k}")
                if i >= 2:
                    stats = response["statistics"]
                    records.append({"query": q, "layer": k, "repeat": i-1, "client_ms": client_ms,
                                    "server_ms": round(stats["elapsed"] * 1000, 3),
                                    "rows_read": stats["rows_read"], "bytes_read": stats["bytes_read"],
                                    "result_rows": len(current)})
    results = [{"query": q, "layer": layer, "runs": repeat,
                "median_client_ms": round(statistics.median(v), 3), "p95_client_ms": percentile(v, .95)}
                for q in queries for layer in layers
                for v in [[row["client_ms"] for row in records if row["query"] == q and row["layer"] == layer]]]
    out = {"mode": MODE, "raw_medium": parts["raw"]["medium"], "timestamp_utc": dt.datetime.now(dt.UTC).isoformat(), "input": setup["source"],
           "computer": info(), "sizes": parts, "summaries": results, "runs": records, "warmup_per_pair": 2,
           "git_revision": os.environ.get("YAMBDA_GIT_REVISION") or "unknown",
           "query_settings": CH_SETTINGS, "repetitions_per_pair": repeat,
           "percentile_method": "nearest rank p95; with fewer than 20 samples this is the maximum, not a stable tail estimate", "query_result_equality": True,
           "method": "interleaved sequential HTTP, query cache off, warm OS caches; no cache flush or external runner"}
    write_json(RESULTS / (MODE + "-bench.json"), out)
    csv_path = RESULTS / (MODE + "-runs.csv")
    tmp = csv_path.with_suffix(".tmp")
    with tmp.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=records[0])
        writer.writeheader()
        writer.writerows(records)
    tmp.replace(csv_path)
    write_chart(out)
    print(json.dumps({"samples": len(records), "mode": MODE, "rows": setup["source"]["rows"], "sizes": parts}))


def write_chart(out):
    def bars(rows, x, y, vmax, label_fn, value_fn, suffix='', colors=None):
        svg = []
        for i, row in enumerate(rows):
            val = value_fn(row)
            dy = y + i * 31
            svg.append(f'<text x="{x}" y="{dy+14}">{label_fn(row)}</text>')
            svg.append(f'<rect x="{x+245}" y="{dy}" width="{max(1,270*val/vmax):.1f}" height="15" rx="3" fill="{colors[i%len(colors)] if colors else "#2f6d69"}"/>')
            svg.append(f'<text x="{x+526}" y="{dy+14}">{val:.3g} {suffix}</text>')
        return "".join(svg)
    sizes = [(k, out["sizes"][k]["bytes"] / 2**20) for k in ("raw","core","mart")]
    med = out["summaries"]
    svg = ('<svg xmlns="http://www.w3.org/2000/svg" width="780" height="580" viewBox="0 0 780 580">'
           '<rect width="780" height="580" fill="#ffffff"/><g fill="#16292a" font-family="Arial,sans-serif" font-size="15">'
           f'<text x="32" y="34" font-size="24" font-weight="bold">Yambda-50M · режим {out["mode"]} · строк {out["input"]["rows"]}</text>'
           '<text x="32" y="69" font-size="17">Физический размер слоя</text>'
           + bars(sizes, 32, 84, max(s[1] for s in sizes), lambda x:x[0], lambda x:x[1], 'MiB')
           + '<text x="32" y="196" font-size="17">Медиана задержки HTTP, после прогрева</text>'
           + bars(med, 32, 211, max(x["median_client_ms"] for x in med), lambda x:x["query"]+' · '+x["layer"], lambda x:x["median_client_ms"], 'ms', ['#7566a0','#2f6d69','#cf8540'])
           + '<text x="32" y="525" font-size="13">Линейная шкала в пределах каждой секции. Числа рядом с полосами — фактические.</text>'
           f'<text x="32" y="549" font-size="13">Raw — {out["raw_medium"]}; ClickHouse — active parts. Прогоны — в CSV.</text></g></svg>')
    (RESULTS / (MODE + "-comparison.svg")).write_text(svg)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=("load","bench"))
    p.add_argument("--require-skip", action="store_true")
    p.add_argument("--repeat", type=int, default=9, choices=range(3,31))
    a = p.parse_args()
    if MODE not in ("smoke","full"):
        raise SystemExit("YAMBA_MODE must be smoke or full")
    RESULTS.mkdir(parents=True, exist_ok=True)
    with (ROOT / ".pipeline.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if a.action == "load":
            load(a.require_skip)
        else:
            bench(a.repeat)
