from datetime import datetime, timedelta

default_args = {
"owner": "member_2_airflow",
"retries": 1,
"retry_delay": timedelta(minutes=2),
}

dag_config = {
"dag_id": "air_quality_daily_aggregation",
"schedule": "@daily",
"start_date": datetime(2026, 12, 1),
"default_args": default_args,
}

if _ _name_ _ == "_ _main_ _":
print("DAG ready:", dag_config["dag_id"])
