import hashlib
import json
import logging
from pathlib import Path

import numpy as np
import pandas as pd

from telecom_etl import transform as T

log = logging.getLogger("telecom_etl.ingest")

SCHEMAS = {
    "regions": ["region", "federal_district", "aliases"],
    "infrastructure": ["cell_id", "region", "city", "technology", "installation_date", "equipment_type", "vendor"],
    "kpi": ["cell_id", "timestamp", "technology", "region", "traffic_volume", "throughput", "latency", "packet_loss", "prb_utilization"],
    "events": ["event_id", "cell_id", "event_timestamp", "event_type", "severity", "description", "resolution_status"],
}
PATTERNS = {
    "regions": "regions*.json",
    "infrastructure": "infrastructure*.csv",
    "kpi": "kpi_batch_*.csv",
    "events": "events_batch_*.json",
}
CLEAN_TABLES = ("bronze.regions", "bronze.infrastructure", "bronze.kpi", "bronze.events", "meta.quarantine", "meta.dq_results")


class SchemaError(Exception):
    pass


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def batch_number(path):
    digits = "".join(ch for ch in Path(path).stem.rsplit("_", 1)[-1] if ch.isdigit())
    return int(digits) if digits else 0


def discover(cfg, entity, until_batch=None):
    files = sorted(Path(cfg.raw_dir).glob(PATTERNS[entity]))
    if until_batch is not None and entity in ("kpi", "events"):
        files = [f for f in files if batch_number(f) <= until_batch]
    return files


def _stringify(df):
    def conv(x):
        if x is None or (isinstance(x, float) and np.isnan(x)):
            return None
        if isinstance(x, (list, tuple)):
            return ";".join(str(i) for i in x)
        return str(x)

    return df.astype("object").apply(lambda col: col.map(conv))


def read_raw(path, entity):
    path = Path(path)
    try:
        if path.suffix == ".csv":
            df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])
        elif entity == "regions":
            df = pd.DataFrame(json.loads(path.read_text(encoding="utf-8"))["regions"])
        else:
            df = pd.DataFrame(json.loads(path.read_text(encoding="utf-8")))
    except (ValueError, KeyError, UnicodeDecodeError, pd.errors.ParserError, pd.errors.EmptyDataError) as exc:
        raise SchemaError(f"unreadable file {path.name}: {exc}") from exc
    missing = [c for c in SCHEMAS[entity] if c not in df.columns]
    if missing:
        raise SchemaError(f"missing columns {missing} in {path.name}")
    extra = [c for c in df.columns if c not in SCHEMAS[entity]]
    df = _stringify(df[SCHEMAS[entity]]).reset_index(drop=True)
    df.attrs["extra_columns"] = extra
    return df


def status_for(failed, total, warn_rate):
    if failed == 0:
        return "pass"
    return "warn" if failed / max(total, 1) <= warn_rate else "fail"


def _cleanup(db, sha):
    for t in CLEAN_TABLES:
        db.execute(f"DELETE FROM {t} WHERE sha256 = ?", [sha])
    db.execute("DELETE FROM meta.file_registry WHERE sha256 = ?", [sha])


def _write_bronze(db, entity, raw, source, sha):
    df = raw.copy()
    df["source_file"] = source
    df["sha256"] = sha
    db.insert_df(f"bronze.{entity}", df)


def _write_quarantine(db, entity, raw, rejects, source, sha):
    if rejects.empty:
        return
    payload = raw.loc[rejects["idx"]].apply(lambda r: json.dumps({k: v for k, v in r.items() if v is not None}, ensure_ascii=False), axis=1)
    q = pd.DataFrame({"entity": entity, "source_file": source, "sha256": sha, "reason": rejects["reason"].to_numpy(), "payload": payload.to_numpy()})
    db.insert_df("meta.quarantine", q)


def write_dq(db, cfg, run_id, entity, checks, source, sha, extra_columns=()):
    rows = list(checks)
    if extra_columns:
        rows.append({"rule": "schema_unexpected_columns", "dimension": "schema", "total": len(SCHEMAS[entity]), "failed": len(extra_columns)})
    rows.append({"rule": "schema_required_columns", "dimension": "schema", "total": len(SCHEMAS[entity]), "failed": 0})
    df = pd.DataFrame(rows)
    df["fail_rate"] = df["failed"] / df["total"].clip(lower=1)
    df["status"] = [status_for(f, t, cfg.dq_warn_rate) for f, t in zip(df["failed"], df["total"])]
    df["run_id"], df["sha256"], df["source_file"], df["entity"] = run_id, sha, source, entity
    db.insert_df("meta.dq_results", df, ["run_id", "sha256", "source_file", "entity", "rule", "dimension", "total", "failed", "fail_rate", "status"])


def _load_regions(db, raw):
    regions = raw[["region", "federal_district"]].dropna(subset=["region"]).drop_duplicates("region", keep="last")
    regions = regions.assign(region=regions["region"].str.strip())
    aliases = {}
    for _, r in raw.dropna(subset=["region"]).iterrows():
        aliases[r["region"].strip().lower()] = r["region"].strip()
        for a in (r["aliases"] or "").split(";"):
            if a.strip():
                aliases[a.strip().lower()] = r["region"].strip()
    db.execute("DELETE FROM silver.region_alias")
    db.execute("DELETE FROM silver.regions")
    db.upsert_df("silver.regions", regions, ["region"])
    db.upsert_df("silver.region_alias", pd.DataFrame({"alias": list(aliases), "region": list(aliases.values())}), ["alias"])
    return len(regions)


def _infra(db):
    return db.df("SELECT cell_id, region, technology FROM silver.infrastructure")


def process_file(db, cfg, run_id, entity, path, force=False):
    path = Path(path)
    sha = sha256_of(path)
    done = db.fetchone("SELECT 1 FROM meta.file_registry WHERE sha256 = ? AND status = 'done'", [sha])
    if done and not force:
        log.info("skip %s (already processed, sha256=%s)", path.name, sha[:10])
        return {"file": path.name, "status": "skipped"}
    log.info("processing %s as %s", path.name, entity)
    try:
        raw = read_raw(path, entity)
        extra = raw.attrs.get("extra_columns", [])
        db.begin()
        _cleanup(db, sha)
        _write_bronze(db, entity, raw, path.name, sha)
        checks, rejects = [], pd.DataFrame({"idx": [], "reason": []})
        if entity == "regions":
            n_ok = _load_regions(db, raw)
        elif entity == "infrastructure":
            alias_map = dict(db.fetchall("SELECT alias, region FROM silver.region_alias"))
            res = T.transform_infrastructure(raw, alias_map, cfg)
            db.upsert_df("silver.infrastructure", res.clean.assign(source_file=path.name), ["cell_id"])
            n_ok, checks, rejects = len(res.clean), res.checks, res.rejects
        elif entity == "kpi":
            last = pd.Series(dict(db.fetchall("SELECT cell_id, max(ts) FROM silver.kpi GROUP BY cell_id")), dtype="datetime64[ns]")
            res = T.transform_kpi(raw, _infra(db), cfg, last)
            db.upsert_df("silver.kpi", res.clean.assign(source_file=path.name), ["cell_id", "ts"])
            n_ok, checks, rejects = len(res.clean), res.checks, res.rejects
        else:
            last = db.fetchone("SELECT max(event_ts) FROM silver.events")[0]
            res = T.transform_events(raw, _infra(db), cfg, pd.Timestamp(last) if last is not None else None)
            db.upsert_df("silver.events", res.clean.assign(source_file=path.name), ["event_id"])
            n_ok, checks, rejects = len(res.clean), res.checks, res.rejects
        _write_quarantine(db, entity, raw, rejects, path.name, sha)
        write_dq(db, cfg, run_id, entity, checks, path.name, sha, extra)
        db.execute(
            "INSERT INTO meta.file_registry VALUES (?, ?, ?, 'done', ?, ?, ?, ?, current_timestamp, NULL)",
            [sha, path.name, entity, len(raw), int(n_ok), int(len(rejects)), run_id],
        )
        db.commit()
        log.info("done %s: in=%d ok=%d quarantined=%d", path.name, len(raw), n_ok, len(rejects))
        return {"file": path.name, "status": "done", "rows_in": len(raw), "rows_ok": int(n_ok), "rows_quarantined": int(len(rejects))}
    except Exception as exc:
        db.rollback()
        log.error("failed %s: %s", path.name, exc)
        db.execute("DELETE FROM meta.file_registry WHERE sha256 = ?", [sha])
        db.execute(
            "INSERT INTO meta.file_registry VALUES (?, ?, ?, 'failed', NULL, NULL, NULL, ?, current_timestamp, ?)",
            [sha, path.name, entity, run_id, str(exc)[:500]],
        )
        return {"file": path.name, "status": "failed", "error": str(exc)}


def ingest_entities(db, cfg, run_id, entities, until_batch=None, force=False):
    results = []
    for entity in entities:
        for path in discover(cfg, entity, until_batch):
            results.append(process_file(db, cfg, run_id, entity, path, force))
    return results
