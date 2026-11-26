"""Capstone step 6: the whole pipeline with `make pipeline`. Stops on the first failure."""
import os
import subprocess
import sys
import time
from pathlib import Path

from masar.config import BRONZE, GOLD, LAKEHOUSE, ROOT, SILVER
from masar.delta.capstone_delta import ensure_constraints
from masar.quality.contract import INTEGRITY, load, validate
from masar.serve.bi_view import build_bi_safe_view
from masar.spark import get_spark
from masar.transform.build_gold import build_zone_hourly_demand

_venv_dbt = Path(sys.executable).with_name("dbt")
DBT = str(_venv_dbt) if _venv_dbt.exists() else "dbt"


def _sh(*cmd, cwd=ROOT):
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src"), "MASAR_HOME": str(ROOT)}
    subprocess.run(cmd, cwd=cwd, env=env, check=True)


def land_bronze():
    if (LAKEHOUSE / "bronze" / "trips" / "_delta_log").exists():
        print("  bronze already landed: skipping")
        return
    _sh(sys.executable, "-m", "masar.ingest.land_bronze")


def register_bronze():
    _sh(sys.executable, "-m", "masar.register")


def build_silver():
    # +silver_trips also builds the staging views, so a clean metastore works
    _sh(DBT, "build", "--select", "+silver_trips", cwd=ROOT / "dbt" / "masar")


def delta_controls():
    ensure_constraints()


def quality_check():
    results = validate(load("silver"))
    for name, r in results.items():
        print(f"  {name:18} passed={r['passed']!s:5} bad_rows={r['bad_rows']}")
    failed = [n for n, r in results.items() if not r["passed"]]
    if failed:
        raise RuntimeError(f"quality checks failed: {failed}")


def layer_counts():
    s = get_spark("counts")
    for name, path in [("bronze/trips", f"{BRONZE}/trips"), ("bronze/drivers", f"{BRONZE}/drivers"),
                       ("bronze/gps_pings", f"{BRONZE}/gps_pings"), ("silver/trips", SILVER),
                       ("gold/zone_hourly_demand", f"{GOLD}/zone_hourly_demand"),
                       ("gold/bi_trips_safe", f"{GOLD}/bi_trips_safe")]:
        print(f"  {name:26} {s.read.format('delta').load(path).count():>9,}")


TASKS = [
    ("land_bronze", land_bronze), ("register_bronze", register_bronze),
    ("build_silver", build_silver), ("delta_controls", delta_controls),
    ("quality_check", quality_check), ("gold_zone_demand", build_zone_hourly_demand),
    ("consumer_bi_safe", build_bi_safe_view), ("layer_counts", layer_counts),
]


def run(retries=2):
    for name, fn in TASKS:
        for attempt in range(retries + 1):
            try:
                if os.environ.get("MASAR_FAIL_TASK") == name:
                    raise RuntimeError("injected failure")
                fn()
                print(f"[{name}] OK")
                break
            except Exception as e:  # noqa: BLE001
                print(f"[{name}] attempt {attempt + 1} failed: {e}")
                if attempt == retries:
                    print("PIPELINE HALTED")
                    sys.exit(1)
                time.sleep(2)


if __name__ == "__main__":
    run()
