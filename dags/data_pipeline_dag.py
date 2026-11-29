import csv
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator


OUT = Path(__file__).resolve().parent / "pipeline_output"

RECORDS = [
    ("Rishi", 92),
    ("Aditya", 86),
    ("Arjun", 97),
    ("Rohan", 88),
    ("Ravi", 96),
]


def read_rows(name):
    with (OUT / name).open(newline="") as f:
        return list(csv.DictReader(f))


def grade(marks):
    return "A+" if marks >= 90 else "A" if marks >= 80 else "B"


def extract_data():
    OUT.mkdir(parents=True, exist_ok=True)
    with (OUT / "raw.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Name", "Marks"])
        w.writerows(RECORDS)
    print(f"Extracted {len(RECORDS)} student records")


def validate_data():
    rows = read_rows("raw.csv")
    missing = sum(1 for r in rows if not r["Marks"].strip())
    invalid = sum(1 for r in rows
                  if r["Marks"].strip() and not 0 <= int(r["Marks"]) <= 100)
    duplicates = len(rows) - len({r["Name"] for r in rows})
    print("Total records:", len(rows))
    print("Missing marks:", missing)
    print("Invalid marks:", invalid)
    print("Duplicate names:", duplicates)
    (OUT / "validation.txt").write_text(
        f"Total: {len(rows)}\nMissing: {missing}\n"
        f"Invalid: {invalid}\nDuplicates: {duplicates}\n")


def clean_data():
    rows = read_rows("raw.csv")
    seen, clean = set(), []
    for r in rows:
        m = r["Marks"].strip()
        if m and 0 <= int(m) <= 100 and r["Name"] not in seen:
            seen.add(r["Name"])
            clean.append({"Name": r["Name"], "Marks": int(m),
                          "Grade": grade(int(m))})
    with (OUT / "processed.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["Name", "Marks", "Grade"])
        w.writeheader()
        w.writerows(clean)
    print("Clean records:", len(clean))


def generate_report():
    rows = read_rows("processed.csv")
    marks = [int(r["Marks"]) for r in rows]
    top = max(rows, key=lambda r: int(r["Marks"]))
    report = (
        "STUDENT MARKS REPORT\n"
        f"Students processed : {len(rows)}\n"
        f"Average marks      : {sum(marks) / len(marks):.1f}\n"
        f"Highest marks      : {top['Name']} ({top['Marks']})\n"
        f"Lowest marks       : {min(marks)}\n"
    )
    (OUT / "report.txt").write_text(report)
    print(report)


def notify():
    msg = "Pipeline status: SUCCESS - all five tasks completed"
    (OUT / "status.txt").write_text(msg + "\n")
    print(msg)


with DAG(
    dag_id="student_marks_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["assignment"],
) as dag:
    t1 = PythonOperator(task_id="extract_data", python_callable=extract_data)
    t2 = PythonOperator(task_id="validate_data", python_callable=validate_data)
    t3 = PythonOperator(task_id="clean_data", python_callable=clean_data)
    t4 = PythonOperator(task_id="generate_report", python_callable=generate_report)
    t5 = PythonOperator(task_id="notify", python_callable=notify)

    t1 >> t2 >> t3 >> t4 >> t5
