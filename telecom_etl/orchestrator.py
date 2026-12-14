import logging
import time
import uuid
from datetime import datetime
from logging.handlers import RotatingFileHandler

from telecom_etl import db as dbmod
from telecom_etl import ingest, marts, quality, report

log = logging.getLogger("telecom_etl")


def setup_logging(cfg):
    cfg.ensure_dirs()
    root = logging.getLogger("telecom_etl")
    if getattr(root, "_configured", False):
        return
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    fh = RotatingFileHandler(cfg.log_dir / "pipeline.log", maxBytes=2_000_000, backupCount=3, encoding="utf-8")
    fh.setFormatter(fmt)
    root.addHandler(sh)
    root.addHandler(fh)
    root.setLevel(logging.INFO)
    root._configured = True


class Pipeline:
    def __init__(self, cfg, until_batch=None, force=False):
        self.cfg = cfg
        self.until_batch = until_batch
        self.force = force
        self.run_id = datetime.now().strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:6]
        self.db = dbmod.connect(cfg)
        self.file_results = []

    def _record(self, step, attempt, status, started, error=None):
        self.db.execute("INSERT INTO meta.pipeline_steps VALUES (?, ?, ?, ?, ?, current_timestamp, ?)", [self.run_id, step, attempt, status, started, error])

    def _step(self, name, fn):
        for attempt in range(1, self.cfg.max_retries + 2):
            started = datetime.now()
            try:
                log.info("step %s attempt %d started", name, attempt)
                out = fn()
                self._record(name, attempt, "success", started)
                log.info("step %s finished", name)
                return out
            except Exception as exc:
                log.error("step %s attempt %d failed: %s", name, attempt, exc)
                self.db.rollback()
                self._record(name, attempt, "failed", started, str(exc)[:500])
                if attempt > self.cfg.max_retries:
                    raise
                time.sleep(self.cfg.retry_delay_s * attempt)

    def steps(self):
        c, d = self.cfg, self.db
        return [
            ("ingest_reference", lambda: self.file_results.extend(ingest.ingest_entities(d, c, self.run_id, ["regions", "infrastructure"], self.until_batch, self.force))),
            ("ingest_facts", lambda: self.file_results.extend(ingest.ingest_entities(d, c, self.run_id, ["kpi", "events"], self.until_batch, self.force))),
            ("quality_checks", lambda: quality.run_post_load_checks(d, c, self.run_id)),
            ("build_marts", lambda: marts.build_marts(d, c)),
            ("report", lambda: report.build_report(d, c)),
        ]

    def run(self):
        self.db.execute("INSERT INTO meta.pipeline_runs VALUES (?, current_timestamp, NULL, 'running', NULL)", [self.run_id])
        log.info("run %s started (until_batch=%s force=%s)", self.run_id, self.until_batch, self.force)
        status, details = "success", ""
        try:
            for name, fn in self.steps():
                self._step(name, fn)
            failed = [r for r in self.file_results if r["status"] == "failed"]
            if failed:
                status = "partial"
                details = "; ".join(f"{r['file']}: {r['error']}" for r in failed)
        except Exception as exc:
            status, details = "failed", str(exc)
        summary = {s: sum(1 for r in self.file_results if r["status"] == s) for s in ("done", "skipped", "failed")}
        self.db.execute("UPDATE meta.pipeline_runs SET finished_at = current_timestamp, status = ?, details = ? WHERE run_id = ?", [status, (details or str(summary))[:1000], self.run_id])
        log.info("run %s finished: %s %s", self.run_id, status, summary)
        return {"run_id": self.run_id, "status": status, "files": summary, "details": details}

    def close(self):
        self.db.close()
