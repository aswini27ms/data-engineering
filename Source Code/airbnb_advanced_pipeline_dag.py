from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import json

# Define the Airflow home and script directories
AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/home/hadoop/airflow")
SCRIPTS_DIR = os.path.join(AIRFLOW_HOME, "scripts")
SCRIPT_PATH = os.path.join(SCRIPTS_DIR, "hello_airbnb_advanced.py")
SUMMARY_PATH = os.path.join(SCRIPTS_DIR, "airbnb_summary.json")

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# Python function to check the summary file
def check_summary_file(**context):
    # Python callable that reads the summary file and prints a short summary to logs
    if not os.path.exists(SUMMARY_PATH):
        print(f"Summary file not found at: {SUMMARY_PATH}")
        return "no_summary"
    
    with open(SUMMARY_PATH) as fh:
        data = json.load(fh)
    
    print("=== Summary file content (from DAG task) ===")
    print(json.dumps(data, indent=2))
    
    return "summary_ok"

# Define the DAG
with DAG(
    dag_id="airbnb_advanced_pipeline_dag",
    default_args=default_args,
    description="Advanced Airbnb pipeline: prepare -> run script -> check summary",
    start_date=datetime(2025, 8, 8),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1
) as dag:
    # Prepare the environment
    prepare_environment = BashOperator(
        task_id="prepare_environment",
        bash_command=(
            'echo "Preparing environment..."; '
            'date; '
            'echo "AIRFLOW_HOME=$AIRFLOW_HOME"; '
            'ls -lah {SCRIPTS_DIR}'.format(SCRIPTS_DIR=SCRIPTS_DIR)
        )
    )

    # Run the main pipeline script
    run_main_pipeline = BashOperator(
        task_id="run_main_pipeline",
        bash_command=f"python3 {SCRIPT_PATH}",
        retries=0
    )

    # Check if the summary file exists and print its content
    check_summary = PythonOperator(
        task_id="check_summary",
        python_callable=check_summary_file,
        provide_context=True
    )

    # Print final summary when DAG is finished
    final_summary = BashOperator(
        task_id="final_summary",
        bash_command='echo "DAG finished. Check logs and /home/hadoop/airflow/scripts/airbnb_summary.json for details"; date'
    )

    # Define the task dependencies
    prepare_environment >> run_main_pipeline >> check_summary >> final_summary

