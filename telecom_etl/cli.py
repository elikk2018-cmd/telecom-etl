import argparse
import json
import sys
import time

from telecom_etl import db as dbmod
from telecom_etl import generate as gen
from telecom_etl import marts, report
from telecom_etl.config import Settings
from telecom_etl.orchestrator import Pipeline, setup_logging

EXIT = {"success": 0, "partial": 2, "failed": 1}


def run_once(cfg, until_batch, force):
    p = Pipeline(cfg, until_batch=until_batch, force=force)
    try:
        result = p.run()
    finally:
        p.close()
    print(json.dumps(result, ensure_ascii=False, indent=1))
    return EXIT[result["status"]]


def main(argv=None):
    parser = argparse.ArgumentParser(prog="telecom_etl")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("generate", help="сгенерировать синтетические источники в data/raw")
    run = sub.add_parser("run", help="запустить пайплайн")
    run.add_argument("--until-batch", type=int, default=None, help="эмуляция поступления: обработать батчи не старше N")
    run.add_argument("--force", action="store_true", help="переобработать уже загруженные файлы (без дублей)")
    run.add_argument("--every", type=int, default=None, help="повторять запуск каждые N секунд")
    reset = sub.add_parser("reset", help="удалить схемы bronze, silver, gold, meta")
    reset.add_argument("--yes", action="store_true", help="подтверждение удаления")
    sub.add_parser("report", help="пересобрать витрины и отчёт")
    args = parser.parse_args(argv)
    cfg = Settings()
    setup_logging(cfg)
    if args.cmd == "generate":
        gen.generate(cfg)
        return 0
    if args.cmd == "reset":
        if not args.yes:
            print("Будут удалены схемы bronze, silver, gold, meta. Повторите с --yes.")
            return 1
        dbmod.reset(cfg)
        return 0
    if args.cmd == "report":
        db = dbmod.connect(cfg)
        try:
            marts.build_marts(db, cfg)
            print(report.build_report(db, cfg))
        finally:
            db.close()
        return 0
    if args.every:
        while True:
            run_once(cfg, args.until_batch, args.force)
            time.sleep(args.every)
    return run_once(cfg, args.until_batch, args.force)


if __name__ == "__main__":
    sys.exit(main())
