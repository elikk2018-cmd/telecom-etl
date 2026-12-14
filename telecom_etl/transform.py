from dataclasses import dataclass, field

import pandas as pd

TECH_MAP = {"4G": "4G", "LTE": "4G", "5G": "5G", "NR": "5G"}
SEVERITIES = {"critical", "major", "minor", "warning"}
STATUSES = {"open", "in_progress", "resolved", "closed"}
TS_FORMATS = ("%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M", "%d.%m.%Y %H:%M:%S", "%Y-%m-%d")


@dataclass
class Result:
    clean: pd.DataFrame
    rejects: pd.DataFrame
    checks: list = field(default_factory=list)


class Validator:
    def __init__(self, df):
        self.df = df.copy()
        self.rej = []
        self.checks = []

    def _mask(self, bad):
        return bad.reindex(self.df.index, fill_value=False).fillna(False).astype(bool)

    def rule(self, name, dimension, bad):
        bad = self._mask(bad)
        self.checks.append({"rule": name, "dimension": dimension, "total": int(len(self.df)), "failed": int(bad.sum())})
        if bad.any():
            self.rej.append(pd.DataFrame({"idx": self.df.index[bad], "reason": name}))
        self.df = self.df[~bad].copy()

    def observe(self, name, dimension, bad):
        bad = self._mask(bad)
        self.checks.append({"rule": name, "dimension": dimension, "total": int(len(self.df)), "failed": int(bad.sum())})

    def result(self, clean):
        if self.rej:
            rej = pd.concat(self.rej, ignore_index=True)
        else:
            rej = pd.DataFrame({"idx": pd.Series(dtype="int64"), "reason": pd.Series(dtype="object")})
        return Result(clean, rej, self.checks)


def parse_ts(s):
    s = s.astype("object")
    out = pd.Series(pd.NaT, index=s.index, dtype="datetime64[ns]")
    for fmt in TS_FORMATS:
        todo = out.isna() & s.notna()
        if not todo.any():
            break
        out[todo] = pd.to_datetime(s[todo], format=fmt, errors="coerce")
    return out


def norm_text(s):
    s = s.astype("object").where(s.notna(), None)
    return s.map(lambda x: x.strip() if isinstance(x, str) else x).replace("", None)


def norm_id(s):
    return norm_text(s).map(lambda x: x.upper() if isinstance(x, str) else x)


def norm_tech(s):
    return norm_text(s).map(lambda x: TECH_MAP.get(x.upper()) if isinstance(x, str) else None)


def to_num(s):
    return pd.to_numeric(s, errors="coerce")


def transform_infrastructure(raw, alias_map, cfg):
    v = Validator(raw)
    d = v.df
    d["cell_id"] = norm_id(d["cell_id"])
    d["region"] = norm_text(d["region"]).map(lambda x: alias_map.get(x.lower()) if isinstance(x, str) else None)
    d["technology"] = norm_tech(d["technology"])
    d["city"] = norm_text(d["city"])
    d["installation_date"] = parse_ts(d["installation_date"])
    d["equipment_type"] = norm_text(d["equipment_type"])
    d["vendor"] = norm_text(d["vendor"])
    v.rule("null_cell_id", "completeness", v.df["cell_id"].isna())
    v.rule("unknown_region", "referential_integrity", v.df["region"].isna())
    v.rule("invalid_technology", "validity", v.df["technology"].isna())
    v.rule("installation_date_in_future", "validity", v.df["installation_date"] > pd.Timestamp(cfg.reference_now))
    v.rule("duplicate_cell_id", "uniqueness", v.df.duplicated("cell_id", keep="last"))
    v.observe("missing_vendor_filled", "completeness", v.df["vendor"].isna())
    v.observe("missing_equipment_filled", "completeness", v.df["equipment_type"].isna())
    d = v.df
    d["vendor"] = d["vendor"].fillna("Unknown")
    d["equipment_type"] = d["equipment_type"].fillna("Unknown")
    d["installation_date"] = d["installation_date"].dt.date
    cols = ["cell_id", "region", "city", "technology", "installation_date", "equipment_type", "vendor"]
    return v.result(d[cols])


def transform_kpi(raw, infra, cfg, last_ts):
    v = Validator(raw)
    d = v.df
    d["cell_id"] = norm_id(d["cell_id"])
    d["ts"] = parse_ts(d["timestamp"])
    d["technology_norm"] = norm_tech(d["technology"])
    v.rule("null_cell_id", "completeness", v.df["cell_id"].isna())
    v.rule("null_timestamp", "completeness", v.df["timestamp"].isna())
    v.rule("invalid_timestamp", "validity", v.df["ts"].isna())
    v.rule("unknown_cell_id", "referential_integrity", ~v.df["cell_id"].isin(set(infra["cell_id"])))
    metrics = list(cfg.ranges)
    for col in metrics:
        before = v.df[col].notna()
        v.df[col] = to_num(v.df[col])
        v.observe(f"type_error_{col}", "validity", before & v.df[col].isna())
    for col in ("traffic_volume", "throughput", "latency"):
        v.rule(f"null_{col}", "completeness", v.df[col].isna())
    for col, (lo, hi) in cfg.ranges.items():
        v.rule(f"out_of_range_{col}", "validity", v.df[col].notna() & ~v.df[col].between(lo, hi))
    v.rule("duplicate_cell_ts", "uniqueness", v.df.duplicated(["cell_id", "ts"], keep="last"))
    d = v.df
    imputed = pd.Series(False, index=d.index)
    for col in ("packet_loss", "prb_utilization"):
        miss = d[col].isna()
        v.observe(f"null_{col}_imputed", "completeness", miss)
        fill = d.groupby("cell_id")[col].transform("median").fillna(d[col].median()).fillna(0.0)
        d[col] = d[col].fillna(fill)
        imputed |= miss
    d["is_imputed"] = imputed
    info = infra.set_index("cell_id")
    ref_tech = d["cell_id"].map(info["technology"])
    ref_region = d["cell_id"].map(info["region"])
    v.observe("technology_mismatch_corrected", "consistency", d["technology_norm"].notna() & (d["technology_norm"] != ref_tech))
    raw_region = d["region"].astype("object").map(lambda x: x.strip().lower() if isinstance(x, str) else x)
    v.observe("region_mismatch_corrected", "consistency", raw_region != ref_region.str.lower())
    d["technology"] = ref_tech
    d["region"] = ref_region
    threshold = d["cell_id"].map(last_ts) - pd.Timedelta(hours=cfg.late_hours)
    d["is_late"] = (d["ts"] < threshold).fillna(False)
    out = d[["cell_id", "ts", "technology", "region"] + metrics + ["is_imputed", "is_late"]].reset_index(drop=True)
    return v.result(out)


def transform_events(raw, infra, cfg, last_event_ts):
    v = Validator(raw)
    d = v.df
    d["event_id"] = norm_id(d["event_id"])
    d["cell_id"] = norm_id(d["cell_id"])
    d["event_ts"] = parse_ts(d["event_timestamp"])
    d["event_type"] = norm_id(d["event_type"])
    d["severity"] = norm_text(d["severity"]).map(lambda x: x.lower() if isinstance(x, str) else x)
    d["resolution_status"] = norm_text(d["resolution_status"]).map(lambda x: x.lower().replace(" ", "_") if isinstance(x, str) else x)
    d["description"] = norm_text(d["description"])
    v.rule("null_event_id", "completeness", v.df["event_id"].isna())
    v.rule("null_cell_id", "completeness", v.df["cell_id"].isna())
    v.rule("null_event_timestamp", "completeness", v.df["event_timestamp"].isna())
    v.rule("invalid_event_timestamp", "validity", v.df["event_ts"].isna())
    v.rule("event_timestamp_in_future", "freshness", v.df["event_ts"] > pd.Timestamp(cfg.reference_now))
    v.rule("unknown_cell_id", "referential_integrity", ~v.df["cell_id"].isin(set(infra["cell_id"])))
    v.rule("invalid_severity", "validity", ~v.df["severity"].isin(SEVERITIES))
    v.rule("invalid_resolution_status", "validity", ~v.df["resolution_status"].isin(STATUSES))
    v.rule("null_event_type", "completeness", v.df["event_type"].isna())
    v.rule("duplicate_event_id", "uniqueness", v.df.duplicated("event_id", keep="last"))
    v.observe("missing_description_filled", "completeness", v.df["description"].isna())
    d = v.df
    d["description"] = d["description"].fillna("")
    if last_event_ts is not None:
        d["is_late"] = d["event_ts"] < (last_event_ts - pd.Timedelta(hours=cfg.late_hours))
    else:
        d["is_late"] = False
    out = d[["event_id", "cell_id", "event_ts", "event_type", "severity", "description", "resolution_status", "is_late"]].reset_index(drop=True)
    return v.result(out)
