import csv
import json
from pathlib import Path

from pyflow import Task, Workflow, run


def read_csv(inputs, params):
    with Path(params["path"]).open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def clean_records(inputs, params):
    return [
        {"name": row["name"].strip(), "amount": int(row["amount"])}
        for row in inputs["read"]
        if row["name"].strip()
    ]


def aggregate(inputs, params):
    return {
        "count": len(inputs["clean"]),
        "total": sum(row["amount"] for row in inputs["clean"]),
    }


def make_report(inputs, params):
    report_path = Path(params["path"])
    report_path.write_text(json.dumps(inputs["aggregate"], sort_keys=True), encoding="utf-8")
    return report_path.read_text(encoding="utf-8")


def build_workflow(csv_path=None, report_path=None):
    example_dir = Path(__file__).parent
    csv_path = csv_path or example_dir / "records.csv"
    report_path = report_path or example_dir / "report.json"

    workflow = Workflow()
    workflow.add_task(Task("read", read_csv, params={"path": csv_path}))
    workflow.add_task(Task("clean", clean_records, dependencies={"read"}))
    workflow.add_task(Task("aggregate", aggregate, dependencies={"clean"}))
    workflow.add_task(
        Task("report", make_report, dependencies={"aggregate"}, params={"path": report_path})
    )
    return workflow


if __name__ == "__main__":
    example_dir = Path(__file__).parent
    workflow = build_workflow(example_dir / "records.csv", example_dir / "report.json")
    execution = run(workflow)
    print(execution.report())
    print(execution.outputs["report"])
