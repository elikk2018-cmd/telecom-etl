import json
import logging

import numpy as np
import pandas as pd

log = logging.getLogger("telecom_etl.generate")

REGIONS = [
    ("Москва", "Центральный", ["moscow", "г. москва", "мск"], ["Москва"]),
    ("Санкт-Петербург", "Северо-Западный", ["spb", "санкт петербург", "питер"], ["Санкт-Петербург"]),
    ("Новосибирская область", "Сибирский", ["новосибирская обл.", "novosibirsk region"], ["Новосибирск", "Бердск"]),
    ("Свердловская область", "Уральский", ["свердловская обл.", "sverdlovsk"], ["Екатеринбург", "Нижний Тагил"]),
    ("Краснодарский край", "Южный", ["краснодарский кр.", "krasnodar"], ["Краснодар", "Сочи"]),
    ("Республика Татарстан", "Приволжский", ["татарстан", "tatarstan"], ["Казань", "Набережные Челны"]),
    ("Самарская область", "Приволжский", ["самарская обл.", "samara"], ["Самара", "Тольятти"]),
    ("Приморский край", "Дальневосточный", ["приморский кр.", "primorsky"], ["Владивосток", "Находка"]),
]
VENDORS = ["Huawei", "Ericsson", "Nokia", "ZTE", "Samsung"]
EQUIPMENT_4G = ["Macro", "Micro", "Small Cell"]
EQUIPMENT_5G = ["Massive MIMO", "Macro", "Small Cell"]
EVENT_TYPES = ["LINK_DOWN", "HIGH_TEMPERATURE", "POWER_FAILURE", "SOFTWARE_ALARM", "HANDOVER_FAILURE", "CONGESTION_ALARM"]
SEVERITIES = ["critical", "major", "minor", "warning"]
STATUSES = ["open", "in_progress", "resolved", "closed"]
DESCRIPTIONS = {
    "LINK_DOWN": "Потеряна связь с транспортной сетью",
    "HIGH_TEMPERATURE": "Температура оборудования выше порога",
    "POWER_FAILURE": "Сбой питания на площадке",
    "SOFTWARE_ALARM": "Программная ошибка модуля управления",
    "HANDOVER_FAILURE": "Рост числа неуспешных хэндоверов",
    "CONGESTION_ALARM": "Перегрузка радиоресурсов ячейки",
}
N_CELLS = 500
N_KPI_CELLS = 30
N_HOURS = 721
STALE_CELL = "C0030"
STALE_FROM = pd.Timestamp("2025-01-20")
FMT = "%Y-%m-%d %H:%M:%S"


def cid(i):
    return f"C{i:04d}"


def regions_payload():
    return {"regions": [{"region": r, "federal_district": fd, "aliases": al} for r, fd, al, _ in REGIONS]}


def build_infrastructure(rng):
    rows = []
    for i in range(1, N_CELLS + 1):
        region, _, _, cities = REGIONS[int(rng.integers(0, len(REGIONS)))]
        tech = "5G" if rng.random() < 0.4 else "4G"
        equip = EQUIPMENT_5G if tech == "5G" else EQUIPMENT_4G
        rows.append({
            "cell_id": cid(i), "region": region, "city": cities[int(rng.integers(0, len(cities)))],
            "technology": tech,
            "installation_date": (pd.Timestamp("2015-01-01") + pd.Timedelta(days=int(rng.integers(0, 3600)))).strftime("%Y-%m-%d"),
            "equipment_type": equip[int(rng.integers(0, len(equip)))],
            "vendor": VENDORS[int(rng.integers(0, len(VENDORS)))],
        })
    clean = pd.DataFrame(rows)
    df = clean.copy()
    pick = rng.choice(np.arange(N_KPI_CELLS, N_CELLS), size=30, replace=False)
    for k in pick[:8]:
        df.at[k, "region"] = [a for r, _, a, _ in REGIONS if r == df.at[k, "region"]][0][0]
    for k in pick[8:13]:
        df.at[k, "cell_id"] = " " + df.at[k, "cell_id"].lower() + " "
    df.loc[pick[13:19], "vendor"] = None
    df.loc[pick[19:21], "installation_date"] = "2031-01-01"
    df.loc[pick[21:22], "region"] = "Атлантида"
    dups = df.iloc[rng.choice(np.arange(0, N_CELLS), size=6, replace=False)].copy()
    dups["vendor"] = "Nokia"
    return pd.concat([df, dups], ignore_index=True), clean


def kpi_from_series(cell, ts, users, down, lat, cong, tech, region, rng):
    n = len(ts)
    traffic = users * down * 0.05
    packet_loss = np.clip(0.05 + cong * rng.uniform(1.5, 4.0, n) + lat / 400 * rng.random(n) + rng.normal(0, 0.05, n), 0, 100)
    prb = np.clip(users / 1000 * 70 + cong * 20 + rng.normal(0, 5, n), 0, 100)
    return pd.DataFrame({
        "cell_id": cell, "timestamp": pd.to_datetime(ts), "technology": tech, "region": region,
        "traffic_volume": traffic.round(3), "throughput": down.round(3), "latency": lat.round(3),
        "packet_loss": packet_loss.round(3), "prb_utilization": prb.round(3),
    })


def build_kpi(rng, clean_infra, base):
    hours = pd.date_range("2025-01-01", periods=N_HOURS, freq="h")
    frames = []
    for i in range(1, N_KPI_CELLS + 1):
        info = clean_infra.iloc[i - 1]
        if base is not None and i <= 5:
            b = base[base["tower_id"] == i].sort_values("timestamp")
            ts, users, down = b["timestamp"].to_numpy(), b["users_connected"].to_numpy(float), b["download_speed"].to_numpy(float)
            lat, cong = b["latency"].to_numpy(float), b["congestion"].to_numpy(float)
        else:
            n = N_HOURS
            ts, users = hours, rng.integers(50, 1000, n).astype(float)
            down, lat = rng.uniform(5, 100, n), rng.uniform(10, 200, n)
            cong = (rng.random(n) < 0.056).astype(float)
        frames.append(kpi_from_series(cid(i), ts, users, down, lat, cong, info["technology"], info["region"], rng))
    kpi = pd.concat(frames, ignore_index=True)
    return kpi[~((kpi["cell_id"] == STALE_CELL) & (kpi["timestamp"] >= STALE_FROM))].reset_index(drop=True)


def inject_kpi_defects(df, rng):
    df = df.astype(object).reset_index(drop=True)
    n = len(df)

    def sample(frac):
        return rng.choice(n, size=max(1, int(n * frac)), replace=False)

    df.loc[sample(0.003), "throughput"] = None
    df.loc[sample(0.005), "packet_loss"] = None
    df.loc[sample(0.003), "prb_utilization"] = None
    df.loc[sample(0.002), "latency"] = -5.0
    df.loc[sample(0.002), "packet_loss"] = 150.0
    df.loc[sample(0.003), "cell_id"] = "C9999"
    df.loc[sample(0.001), "cell_id"] = None
    df.loc[sample(0.002), "traffic_volume"] = "n/a"
    idx = sample(0.005)
    df.loc[idx, "timestamp"] = pd.to_datetime(df.loc[idx, "timestamp"]).dt.strftime("%d/%m/%Y %H:%M")
    df.loc[sample(0.005), "technology"] = "LTE"
    df.loc[sample(0.002), "timestamp"] = "not-a-date"
    dups = df.iloc[rng.choice(n, size=max(1, int(n * 0.005)), replace=False)]
    return pd.concat([df, dups], ignore_index=True)


def fmt_ts(df):
    df = df.copy()
    df["timestamp"] = pd.to_datetime(df["timestamp"]).dt.strftime(FMT)
    return df


def write_kpi_batches(kpi, rng, out):
    cuts = [pd.Timestamp("2025-01-01"), pd.Timestamp("2025-01-16"), pd.Timestamp("2025-01-26"), pd.Timestamp("2025-02-02")]
    for b in range(3):
        part = fmt_ts(kpi[(kpi["timestamp"] >= cuts[b]) & (kpi["timestamp"] < cuts[b + 1])])
        if b == 2:
            early = kpi[(kpi["timestamp"] >= "2025-01-03") & (kpi["timestamp"] < "2025-01-05") & (kpi["cell_id"].isin([cid(i) for i in range(1, 11)]))].copy()
            early["throughput"] = (early["throughput"] * 1.01).round(3)
            part = pd.concat([part, fmt_ts(early)], ignore_index=True)
        part = inject_kpi_defects(part, rng)
        part.sample(frac=1.0, random_state=int(rng.integers(0, 1_000_000))).to_csv(out / f"kpi_batch_{b + 1:02d}.csv", index=False)


def build_events(rng):
    n = 1500
    weights = np.where(np.arange(1, N_CELLS + 1) <= N_KPI_CELLS, 12.0, 1.0)
    cells = rng.choice(np.arange(1, N_CELLS + 1), size=n, p=weights / weights.sum())
    ts = pd.Timestamp("2025-01-01") + pd.to_timedelta(rng.integers(0, 30 * 24 * 3600, n), unit="s")
    types = rng.choice(EVENT_TYPES, size=n)
    df = pd.DataFrame({
        "event_id": [f"E{i:06d}" for i in range(1, n + 1)], "cell_id": [cid(c) for c in cells], "event_timestamp": ts,
        "event_type": types, "severity": rng.choice(SEVERITIES, size=n, p=[0.1, 0.25, 0.4, 0.25]),
        "description": [DESCRIPTIONS[t] for t in types], "resolution_status": rng.choice(STATUSES, size=n, p=[0.2, 0.15, 0.4, 0.25]),
    })
    return df.sort_values("event_timestamp").reset_index(drop=True)


def inject_event_defects(df, rng):
    df = df.astype(object).reset_index(drop=True)
    n = len(df)

    def sample(frac):
        return rng.choice(n, size=max(1, int(n * frac)), replace=False)

    df.loc[sample(0.01), "cell_id"] = "C9999"
    df.loc[sample(0.005), "event_timestamp"] = None
    idx = sample(0.01)
    df.loc[idx, "severity"] = df.loc[idx, "severity"].astype(str).str.upper()
    df.loc[sample(0.005), "severity"] = "sev9"
    df.loc[sample(0.01), "resolution_status"] = "In Progress"
    df.loc[sample(0.005), "resolution_status"] = "unknown"
    df.loc[sample(0.01), "description"] = None
    idx = sample(0.01)
    df.loc[idx, "event_timestamp"] = pd.to_datetime(df.loc[idx, "event_timestamp"], errors="coerce").dt.strftime("%Y-%m-%dT%H:%M:%S")
    df.loc[sample(0.004), "event_timestamp"] = "2031-01-01 00:00:00"
    dups = df.iloc[rng.choice(n, size=5, replace=False)]
    return pd.concat([df, dups], ignore_index=True)


def write_events_batches(events, rng, out):
    first = events[events["event_timestamp"] < "2025-01-16"].copy()
    second = events[events["event_timestamp"] >= "2025-01-16"].copy()
    upd = first.sample(40, random_state=int(rng.integers(0, 1_000_000))).copy()
    upd["resolution_status"] = "resolved"
    for b, part in enumerate([first, pd.concat([second, upd], ignore_index=True)], 1):
        part = part.copy()
        part["event_timestamp"] = pd.to_datetime(part["event_timestamp"]).dt.strftime(FMT)
        part = inject_event_defects(part, rng)
        records = json.loads(part.to_json(orient="records", force_ascii=False))
        (out / f"events_batch_{b:02d}.json").write_text(json.dumps(records, ensure_ascii=False, indent=1), encoding="utf-8")


def generate(cfg):
    rng = np.random.default_rng(cfg.seed)
    out = cfg.raw_dir
    out.mkdir(parents=True, exist_ok=True)
    for old in list(out.glob("*.csv")) + list(out.glob("*.json")):
        old.unlink()
    base = pd.read_csv(cfg.source_csv) if cfg.source_csv.exists() else None
    log.info("source csv: %s", "found" if base is not None else "missing, KPI fully synthetic")
    (out / "regions.json").write_text(json.dumps(regions_payload(), ensure_ascii=False, indent=1), encoding="utf-8")
    infra_raw, infra_clean = build_infrastructure(rng)
    infra_raw.to_csv(out / "infrastructure.csv", index=False)
    write_kpi_batches(build_kpi(rng, infra_clean, base), rng, out)
    write_events_batches(build_events(rng), rng, out)
    files = sorted(p.name for p in out.iterdir())
    log.info("generated %s", files)
    return files
