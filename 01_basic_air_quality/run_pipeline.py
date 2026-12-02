"""run_pipeline.py - the ORCHESTRATOR: one command runs every step in order.

    python run_pipeline.py --source live      # real Open-Meteo data
    python run_pipeline.py --source sample    # offline test data (synthetic!)

extract -> transform -> validate -> load -> report. If any step fails, the run
stops, logs why, records a 'failed' run, and exits non-zero so a scheduler
(Task Scheduler, cron, GitHub Actions) can alert someone.
"""
import argparse
import logging
import sys
import time

import config as C
import extract
import load
import report
import transform
import validate


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["live", "sample"], default="live")
    ap.add_argument("--days", type=int, default=C.PAST_DAYS)
    args = ap.parse_args()

    C.LOG_DIR.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        handlers=[logging.FileHandler(C.LOG_DIR / "pipeline.log", encoding="utf-8"),
                                  logging.StreamHandler(sys.stdout)])
    log = logging.getLogger("pipeline")
    db = C.DB_DIR / f"air_quality_{args.source}.db"
    q = {"source": args.source}
    t0 = time.time()
    try:
        log.info("STEP 1/5 extract (%s)", args.source)
        aq, wx = extract.extract(args.source, args.days)
        log.info("STEP 2/5 transform")
        df = transform.transform(aq, wx, q)
        log.info("STEP 3/5 validate")
        checks = validate.run_checks(df, args.source)
        log.info("STEP 4/5 load")
        loaded, total = load.upsert(df, db)
        load.log_run(db, args.source, loaded, "success", q)
        log.info("upserted %d rows; table now holds %d", loaded, total)
        log.info("STEP 5/5 report")
        path, k = report.build(db, args.source, q, checks)
        log.info("DONE in %.1fs -> %s", time.time() - t0, path)
        log.info("latest PM2.5=%s | 24h avg=%s | worst hour=%02d:00", k["latest_pm25"], k["avg_24h"], k["worst_hour"])
    except Exception as e:
        log.exception("PIPELINE FAILED: %s", e)
        try:
            load.log_run(db, args.source, 0, "failed", {**q, "error": str(e)})
        except Exception:
            pass
        sys.exit(1)


if __name__ == "__main__":
    main()
