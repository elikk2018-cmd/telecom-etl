import pandas as pd
import pytest

from telecom_etl import transform as T
from telecom_etl.config import Settings

CFG = Settings()
INFRA = pd.DataFrame({"cell_id": ["C0001", "C0002"], "region": ["Москва", "Самарская область"], "technology": ["4G", "5G"]})
ALIASES = {"москва": "Москва", "moscow": "Москва", "самарская область": "Самарская область"}


def kpi_row(**kw):
    row = {"cell_id": "C0001", "timestamp": "2025-01-01 00:00:00", "technology": "4G", "region": "Москва", "traffic_volume": "10",
           "throughput": "50", "latency": "40", "packet_loss": "0.5", "prb_utilization": "30"}
    row.update(kw)
    return row


def frame(rows):
    raw = pd.DataFrame(rows).astype("object")
    return raw.where(raw.notna(), None)


def run_kpi(rows, last=None):
    return T.transform_kpi(frame(rows), INFRA, CFG, pd.Series(last or {}, dtype="datetime64[ns]"))


def reasons(res):
    return sorted(res.rejects["reason"].tolist())


def test_parse_ts_multiple_formats():
    s = pd.Series(["2025-01-01 10:00:00", "01/01/2025 10:00", "2025-01-01T10:00:00", "garbage", None])
    out = T.parse_ts(s)
    assert out.iloc[:3].nunique() == 1
    assert out.iloc[3:].isna().all()


def test_parse_ts_date_only():
    assert T.parse_ts(pd.Series(["2031-01-01"])).iloc[0] == pd.Timestamp("2031-01-01")


def test_kpi_valid_row_passes():
    res = run_kpi([kpi_row()])
    assert len(res.clean) == 1 and res.rejects.empty


@pytest.mark.parametrize("override,reason", [
    ({"cell_id": None}, "null_cell_id"),
    ({"timestamp": "bad"}, "invalid_timestamp"),
    ({"cell_id": "C9999"}, "unknown_cell_id"),
    ({"throughput": None}, "null_throughput"),
    ({"latency": "-1"}, "out_of_range_latency"),
    ({"packet_loss": "101"}, "out_of_range_packet_loss"),
    ({"prb_utilization": "100.5"}, "out_of_range_prb_utilization"),
    ({"traffic_volume": "n/a"}, "null_traffic_volume"),
])
def test_kpi_rejections(override, reason):
    res = run_kpi([kpi_row(**override)])
    assert reasons(res) == [reason]
    assert res.clean.empty


def test_kpi_duplicates_keep_last():
    res = run_kpi([kpi_row(throughput="10"), kpi_row(throughput="20")])
    assert reasons(res) == ["duplicate_cell_ts"]
    assert res.clean["throughput"].tolist() == [20.0]


def test_kpi_imputation_and_flags():
    res = run_kpi([kpi_row(packet_loss=None), kpi_row(timestamp="2025-01-01 01:00:00", packet_loss="1.5")])
    assert res.clean["is_imputed"].tolist() == [True, False]
    assert res.clean["packet_loss"].tolist() == [1.5, 1.5]


def test_kpi_technology_and_region_taken_from_reference():
    res = run_kpi([kpi_row(technology="NR", region="moscow")])
    assert res.clean.iloc[0]["technology"] == "4G"
    assert res.clean.iloc[0]["region"] == "Москва"
    assert [c for c in res.checks if c["rule"] == "technology_mismatch_corrected"][0]["failed"] == 1


def test_kpi_late_flag():
    res = run_kpi([kpi_row(timestamp="2025-01-01 00:00:00")], last={"C0001": pd.Timestamp("2025-01-10")})
    assert res.clean["is_late"].tolist() == [True]
    res = run_kpi([kpi_row(timestamp="2025-01-09 23:00:00")], last={"C0001": pd.Timestamp("2025-01-10")})
    assert res.clean["is_late"].tolist() == [False]


def test_checks_total_decreases_along_rules():
    res = run_kpi([kpi_row(), kpi_row(cell_id=None, timestamp="2025-01-01 01:00:00")])
    assert [c["total"] for c in res.checks if c["rule"] in ("null_cell_id", "null_timestamp")] == [2, 1]


def ev_row(**kw):
    row = {"event_id": "E1", "cell_id": "C0001", "event_timestamp": "2025-01-05 10:00:00", "event_type": "link_down",
           "severity": "CRITICAL", "description": None, "resolution_status": "In Progress"}
    row.update(kw)
    return row


def run_events(rows):
    return T.transform_events(frame(rows), INFRA, CFG, None)


def test_events_normalisation():
    r = run_events([ev_row()]).clean.iloc[0]
    assert (r["severity"], r["resolution_status"], r["event_type"], r["description"]) == ("critical", "in_progress", "LINK_DOWN", "")


@pytest.mark.parametrize("override,reason", [
    ({"severity": "sev9"}, "invalid_severity"),
    ({"resolution_status": "weird"}, "invalid_resolution_status"),
    ({"event_timestamp": None}, "null_event_timestamp"),
    ({"event_timestamp": "2031-01-01 00:00:00"}, "event_timestamp_in_future"),
    ({"cell_id": "C9999"}, "unknown_cell_id"),
])
def test_events_rejections(override, reason):
    assert reasons(run_events([ev_row(**override)])) == [reason]


def test_infra_alias_resolution_and_rules():
    raw = frame([
        {"cell_id": " c0001 ", "region": "moscow", "city": "Москва", "technology": "LTE", "installation_date": "2020-01-01", "equipment_type": "Macro", "vendor": None},
        {"cell_id": "C0002", "region": "Атлантида", "city": "x", "technology": "5G", "installation_date": "2020-01-01", "equipment_type": "Macro", "vendor": "ZTE"},
        {"cell_id": "C0003", "region": "москва", "city": "x", "technology": "5G", "installation_date": "2031-01-01", "equipment_type": "Macro", "vendor": "ZTE"},
    ])
    res = T.transform_infrastructure(raw, ALIASES, CFG)
    assert reasons(res) == ["installation_date_in_future", "unknown_region"]
    r = res.clean.iloc[0]
    assert (r["cell_id"], r["region"], r["technology"], r["vendor"]) == ("C0001", "Москва", "4G", "Unknown")
