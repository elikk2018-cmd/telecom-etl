import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB_URL = "postgresql://telecom:telecom@127.0.0.1:55432/telecom"


def _env(name, default):
    return os.environ.get(name, default)


@dataclass
class Settings:
    root: Path = ROOT
    db_url: str = field(default_factory=lambda: _env("TELECOM_DB_URL", DEFAULT_DB_URL))
    raw_dir: Path = field(default_factory=lambda: Path(_env("TELECOM_RAW_DIR", str(ROOT / "data" / "raw"))))
    source_csv: Path = field(default_factory=lambda: Path(_env("TELECOM_SOURCE_CSV", str(ROOT / "data" / "source" / "Telecom_Network_Data_Data_Engineer.csv"))))
    log_dir: Path = field(default_factory=lambda: Path(_env("TELECOM_LOG_DIR", str(ROOT / "logs"))))
    report_dir: Path = field(default_factory=lambda: Path(_env("TELECOM_REPORT_DIR", str(ROOT / "reports"))))
    seed: int = int(_env("TELECOM_SEED", "42"))
    reference_now: str = _env("TELECOM_REFERENCE_NOW", "2025-01-31 06:00:00")
    late_hours: int = int(_env("TELECOM_LATE_HOURS", "24"))
    freshness_hours: int = int(_env("TELECOM_FRESHNESS_HOURS", "24"))
    dq_warn_rate: float = float(_env("TELECOM_DQ_WARN_RATE", "0.05"))
    max_retries: int = int(_env("TELECOM_MAX_RETRIES", "2"))
    retry_delay_s: float = float(_env("TELECOM_RETRY_DELAY", "1"))
    sla_latency_ms: float = 150.0
    sla_packet_loss_pct: float = 2.0
    sla_prb_pct: float = 85.0
    ranges: dict = field(default_factory=lambda: {
        "traffic_volume": (0.0, 100000.0),
        "throughput": (0.0, 1000.0),
        "latency": (0.0, 2000.0),
        "packet_loss": (0.0, 100.0),
        "prb_utilization": (0.0, 100.0),
    })

    def ensure_dirs(self):
        for p in (self.raw_dir, self.log_dir, self.report_dir):
            Path(p).mkdir(parents=True, exist_ok=True)
