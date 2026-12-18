"""Pin and load a single official Yambda-50M Parquet, not event-specific duplicates."""
import hashlib
import io
import json
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen

import pyarrow as pa
import pyarrow.parquet as pq

MANIFEST = json.loads(Path(__file__).with_name("manifest.json").read_text())
URL = f"https://huggingface.co/datasets/{MANIFEST['repository']}/resolve/{MANIFEST['revision']}/{MANIFEST['path']}?download=true"
FIELDS = ("uid", "item_id", "timestamp", "is_organic", "event_type", "played_ratio_pct", "track_length_seconds")
SAMPLE_LIMIT = 100_000


def elapsed(start):
    return round(time.perf_counter() - start, 6)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def write_json(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    tmp.replace(path)


class HTTPParquet(io.RawIOBase):
    """Bounded HTTP Range (the smoke never downloads a full copy as fallback)."""

    def __init__(self):
        super().__init__()
        self.pos = self.transferred = self.requests = 0

    def seekable(self):
        return True

    def readable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, offset, whence=0):
        position = {0: 0, 1: self.pos, 2: MANIFEST["bytes"]}[whence] + offset
        if position < 0:
            raise OSError("Negative seek")
        self.pos = position
        return position

    def read(self, size=-1):
        end = MANIFEST["bytes"] if size < 0 else min(self.pos + size, MANIFEST["bytes"])
        total = end - self.pos
        if total <= 0:
            return b""
        if total > 64 * 1024**2:
            raise OSError("Sample would request more than 64 MiB in one range; refusing")
        if self.transferred + total > 128 * 1024**2:
            raise OSError("Sample network budget >128 MiB; refusing")
        req = Request(URL, headers={"Range": f"bytes={self.pos}-{end-1}", "Accept-Encoding": "identity"})
        error = None
        for delay in (0, 1, 3):
            time.sleep(delay)
            try:
                with urlopen(req, timeout=22) as response:
                    expected = f"bytes {self.pos}-{end-1}/{MANIFEST['bytes']}"
                    if response.status != 206 or response.headers.get("Content-Range") != expected:
                        raise ValueError(f"Expected exact HTTP 206 for smoke: {expected}")
                    data = response.read(total + 1)
                if len(data) != total:
                    raise OSError("Partial response ended early")
                self.pos = end
                self.requests += 1
                self.transferred += total
                return data
            except OSError as e:
                error = e
        raise OSError("Yambda Range failed; no full fallback during smoke") from error


def source_schema(pf):
    if set(pf.schema_arrow.names) != set(FIELDS):
        raise ValueError("Unexpected official schema: " + str(pf.schema_arrow))
    types = {f.name: f.type for f in pf.schema_arrow}
    for name in ("uid", "item_id", "timestamp", "is_organic", "played_ratio_pct", "track_length_seconds"):
        if not (pa.types.is_integer(types[name]) or (name == "is_organic" and pa.types.is_boolean(types[name]))):
            raise ValueError(f"{name} must be integral: {types[name]}")
    enum = types["event_type"]
    if pa.types.is_dictionary(enum):
        enum = enum.value_type
    if not (pa.types.is_string(enum) or pa.types.is_large_string(enum)):
        raise ValueError(f"Unexpected event_type: {enum}")
    return {name: str(t) for name, t in types.items()}


def prepare(mode, data_dir):
    if mode not in ("smoke", "full"):
        raise ValueError("Unknown input mode")
    data_dir.mkdir(parents=True, exist_ok=True)
    tag = "sample-100k-v1" if mode == "smoke" else "full"
    path = data_dir / f"{MANIFEST['revision']}-{tag}.parquet"
    meta_path = path.with_suffix(".manifest.json")
    start = time.perf_counter()
    if path.exists() and meta_path.exists():
        meta = json.loads(meta_path.read_text())
        actual_hash = digest(path)
        if (meta["revision"] != MANIFEST["revision"] or meta["mode"] != mode
                or meta.get("official_sha256") != MANIFEST["sha256"]
                or meta.get("official_rows") != MANIFEST["rows"]
                or meta["bytes"] != path.stat().st_size or meta["object_sha256"] != actual_hash
                or meta["rows"] != pq.ParquetFile(path).metadata.num_rows
                or (mode == "full" and (actual_hash != MANIFEST["sha256"]
                                        or meta["bytes"] != MANIFEST["bytes"]
                                        or meta["rows"] != MANIFEST["rows"]))):
            raise ValueError("Local source cache mismatch; do not silently reuse")
        return path, meta, elapsed(start), True

    tmp = path.with_suffix(".part")
    if mode == "smoke":
        full = data_dir / f"{MANIFEST['revision']}-full.parquet"
        has_full = full.is_file() and full.stat().st_size == MANIFEST["bytes"] and digest(full) == MANIFEST["sha256"]
        with full.open("rb") if has_full else HTTPParquet() as raw:
            pf = pq.ParquetFile(raw)
            official_rows = pf.metadata.num_rows
            schema = source_schema(pf)
            if pf.num_row_groups < 1:
                raise ValueError("No row groups in official Parquet")
            # Deterministic slices spread across physically sorted input. Demo, not a random sample.
            indices = sorted(set((pf.num_row_groups - 1) * k // 3 for k in range(4)))
            samples = []
            remaining = SAMPLE_LIMIT
            for i, index in enumerate(indices):
                take = remaining // (len(indices)-i)
                if take:
                    table = pf.read_row_group(index, columns=FIELDS, use_threads=False).slice(0, take)
                    samples.append(table)
                    remaining -= table.num_rows
            bundle = pa.concat_tables(samples)
            pq.write_table(bundle, tmp, compression="zstd", row_group_size=50_000)
            meta = {"sample_groups": indices, "sample_rows_per_group": [t.num_rows for t in samples],
                    "range_requests": getattr(raw, "requests", 0), "bytes_from_hf": getattr(raw, "transferred", 0), "sliced_cached_official": has_full,
                    "official_rows": official_rows, "official_schema": schema}
    else:
        started = time.perf_counter()
        error = None
        for delay in (0, 1, 3):
            time.sleep(delay)
            try:
                with urlopen(Request(URL, headers={"Accept-Encoding": "identity"}), timeout=80) as resp, tmp.open("wb") as target:
                    # Clamp to expected bytes + 1 if an upstream redirect misbehaves.
                    remaining = MANIFEST["bytes"] + 1
                    while remaining:
                        buf = resp.read(min(remaining, 1024 * 1024))
                        if not buf:
                            break
                        target.write(buf)
                        remaining -= len(buf)
                if tmp.stat().st_size != MANIFEST["bytes"] or digest(tmp) != MANIFEST["sha256"]:
                    raise ValueError("Official file size or SHA-256 differs from manifest")
                error = None
                break
            except OSError as e:
                error = e
        if error:
            raise error
        pf = pq.ParquetFile(tmp)
        meta = {"official_rows": pf.metadata.num_rows, "official_schema": source_schema(pf),
                "bytes_from_hf": tmp.stat().st_size, "download_and_hash_s": elapsed(started)}
    physical = pq.ParquetFile(tmp)
    if meta["official_rows"] != MANIFEST["rows"]:
        raise ValueError("Official Parquet footer row count differs from pinned manifest")
    meta.update({"mode": mode, "repository": MANIFEST["repository"], "revision": MANIFEST["revision"],
                 "source": MANIFEST["path"], "official_sha256": MANIFEST["sha256"],
                 "object_sha256": digest(tmp), "rows": physical.metadata.num_rows,
                 "bytes": tmp.stat().st_size, "row_groups": physical.num_row_groups,
                 "schema": source_schema(physical)})
    tmp.replace(path)
    write_json(meta_path, meta)
    return path, meta, elapsed(start), False


if __name__ == "__main__":
    path, meta, seconds, cached = prepare(sys.argv[1], Path(sys.argv[2]))
    print(json.dumps({**meta, "prepare_s": seconds, "cached": cached}, ensure_ascii=False))
