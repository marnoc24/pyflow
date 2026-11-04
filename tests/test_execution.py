import csv
import json

import pytest

from pyflow import Task, TaskExecutionError, TaskStatus, Workflow, run


def test_execution_passes_direct_dependency_outputs_and_params():
    workflow = Workflow()
    workflow.add_task(Task("first", lambda inputs, params: params["value"], params={"value": 4}))
    workflow.add_task(
        Task(
            "second",
            lambda inputs, params: inputs["first"] + params["value"],
            dependencies={"first"},
            params={"value": 3},
        )
    )

    result = run(workflow)

    assert result.outputs == {"first": 4, "second": 7}
    assert result.task_states["first"].status is TaskStatus.SUCCEEDED
    assert result.task_states["second"].status is TaskStatus.SUCCEEDED
    assert result.duration >= 0


def test_empty_workflow_succeeds():
    result = run(Workflow())

    assert result.succeeded
    assert result.outputs == {}
    assert result.task_states == {}


def test_failure_marks_remaining_tasks_skipped():
    workflow = Workflow()
    workflow.add_task(Task("a", lambda inputs, params: 1))

    def fail(inputs, params):
        raise ValueError("bad input")

    workflow.add_task(Task("b", fail, dependencies={"a"}))
    workflow.add_task(Task("c", lambda inputs, params: 3, dependencies={"b"}))
    workflow.add_task(Task("independent", lambda inputs, params: 4))

    with pytest.raises(TaskExecutionError) as error:
        run(workflow)

    result = error.value.result
    assert error.value.task_name == "b"
    assert isinstance(error.value.__cause__, ValueError)
    assert result.succeeded is False
    assert result.task_states["b"].status is TaskStatus.FAILED
    assert result.task_states["c"].status is TaskStatus.SKIPPED
    assert result.task_states["independent"].status is TaskStatus.SKIPPED


def test_csv_to_json_workflow(tmp_path):
    source = tmp_path / "records.csv"
    report = tmp_path / "report.json"
    with source.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=["name", "amount"])
        writer.writeheader()
        writer.writerows([{"name": " A ", "amount": "2"}, {"name": "", "amount": "9"}])

    from examples.csv_workflow import build_workflow

    result = run(build_workflow(source, report))

    assert json.loads(result.outputs["report"]) == {"count": 1, "total": 2}
    assert json.loads(report.read_text(encoding="utf-8")) == {"count": 1, "total": 2}
