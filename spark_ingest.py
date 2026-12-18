"""A single local Spark batch: verified MinIO bytes -> typed Parquet -> staging Core."""
import hashlib
import http.client
import os
import re
import tempfile
from pathlib import Path
from urllib.parse import urlencode, urlsplit

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, IntegralType, StringType

from source import FIELDS

CORE = ("uid", "item_id", "relative_second", "is_organic", "event_type", "played_ratio_pct", "track_length_seconds")


def normalized(raw):
    types = {item.name: item.dataType for item in raw.schema}
    if len(raw.columns) != len(FIELDS) or set(types) != set(FIELDS) or not isinstance(types["event_type"], StringType):
        raise ValueError("Unexpected Raw Parquet schema")
    # Validate unsigned domains before writing: Spark uses signed integral types.
    def number(name, bits, cast, nullable=False):
        value = F.col(name)
        if name == "is_organic" and isinstance(types[name], BooleanType):
            value = value.cast("int")
        elif not isinstance(types[name], IntegralType):
            raise ValueError(f"{name}: expected integral Parquet type")
        ok = value.between(0, (1 << bits) - 1)
        if nullable:
            ok = ok | value.isNull()
        return F.when(ok, value.cast(cast)).otherwise(F.raise_error(F.lit(f"Invalid {name}")))

    event = F.col("event_type")
    return raw.select(number("uid", 32, "long").alias("uid"),
                      number("item_id", 32, "long").alias("item_id"),
                      number("timestamp", 32, "long").alias("relative_second"),
                      number("is_organic", 1, "int").alias("is_organic"),
                      F.when(event.isin("listen", "like", "dislike", "unlike", "undislike"), event)
                       .otherwise(F.raise_error(F.lit("Invalid event_type"))).alias("event_type"),
                      number("played_ratio_pct", 16, "int", True).alias("played_ratio_pct"),
                      number("track_length_seconds", 32, "long", True).alias("track_length_seconds"))


def insert_part(core, path):
    if not re.fullmatch(r"[a-zA-Z_]\w*\.[a-zA-Z_]\w*", core, re.ASCII):
        raise ValueError("Invalid staging table name")
    url = urlsplit(os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:18123"))
    connection_cls = {"http": http.client.HTTPConnection, "https": http.client.HTTPSConnection}[url.scheme]
    query = f"INSERT INTO {core} ({','.join(CORE)}) FORMAT Parquet"
    params = urlencode({"query": query, "wait_end_of_query": 1, "max_threads": 2, "max_insert_threads": 1})
    client = connection_cls(url.hostname, url.port, timeout=1200)
    try:
        with path.open("rb") as data:
            client.request("POST", "/?" + params, data, {
                "Content-Length": str(path.stat().st_size), "Content-Type": "application/octet-stream",
                "X-ClickHouse-User": os.environ.get("CLICKHOUSE_USER", "research"),
                "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"]})
            response = client.getresponse()
            if response.status != 200 or response.read(1):
                raise RuntimeError(f"Staging Core insert failed (HTTP {response.status})")
    finally:
        client.close()


def load_core(client, bucket, key, source, core, work_dir):
    """Write only into a fresh unpublished table; warehouse.py owns publication/retry."""
    with tempfile.TemporaryDirectory(dir=work_dir, prefix="spark-batch-") as temp:
        root = Path(temp).resolve()
        raw, output = root / "raw.parquet", root / "prepared"
        client.fget_object(bucket, key, str(raw))
        with raw.open("rb") as stream:
            if raw.stat().st_size != source["bytes"] or hashlib.file_digest(stream, "sha256").hexdigest() != source["object_sha256"]:
                raise ValueError("MinIO object differs from source manifest")
        spark = (SparkSession.builder.master("local[2]").appName("Yambda Core")
                 .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
                 .config("spark.driver.memory", "512m").config("spark.ui.enabled", "false")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", str(root / "sql")).config("spark.local.dir", str(root / "tmp"))
                 .getOrCreate())
        try:
            normalized(spark.read.parquet(str(raw))).write.option("compression", "zstd").parquet(str(output))
            version = spark.version
        finally:
            spark.stop()
        parts = sorted(output.glob("part-*.parquet"))
        if not parts or not (output / "_SUCCESS").is_file():
            raise ValueError("Spark did not finish writing the batch")
        for part in parts:
            insert_part(core, part)
        return {"spark_version": version, "parts": len(parts), "transport": "minio+local-spark+http-parquet"}
