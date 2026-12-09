"""Run Gold directly for local debugging; the normal entrypoint is Airflow."""

import argparse

from chicago_taxi.gold import run_gold

parser = argparse.ArgumentParser(description="Build Gold metrics for a date window")
parser.add_argument("start_date")
parser.add_argument("end_date", help="exclusive end date")
args = parser.parse_args()
print(run_gold(args.start_date, args.end_date))
