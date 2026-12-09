"""Run Silver directly for local debugging; the normal entrypoint is Airflow."""

import argparse

from chicago_taxi.silver import run_silver

parser = argparse.ArgumentParser(description="Build Silver and quarantine for a date window")
parser.add_argument("start_date")
parser.add_argument("end_date", help="exclusive end date")
args = parser.parse_args()
print(run_silver(args.start_date, args.end_date))
