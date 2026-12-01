import json
from pathlib import Path
import shutil

import pytest

from pyflow.cli import main


EXAMPLE = Path(__file__).parents[1] / "examples" / "csv_workflow.py"


def test_validate_command(capsys):
    assert main(["validate", str(EXAMPLE)]) == 0
    assert "Workflow is valid (4 tasks)." in capsys.readouterr().out


def test_verbose_logs_diagnostics(capsys):
    assert main(["validate", str(EXAMPLE), "--verbose"]) == 0
    assert "DEBUG: Loading workflow from" in capsys.readouterr().err


def test_plan_command_displays_execution_layers(capsys):
    assert main(["plan", str(EXAMPLE)]) == 0
    output = capsys.readouterr().out
    assert "Layer 1: read" in output
    assert "Layer 2: clean" in output
    assert "Layer 3: aggregate" in output
    assert "Layer 4: report" in output


def test_run_command_reports_status_and_writes_expected_json(tmp_path, capsys):
    workflow = tmp_path / "csv_workflow.py"
    shutil.copy(EXAMPLE, workflow)
    shutil.copy(EXAMPLE.with_name("records.csv"), tmp_path / "records.csv")

    assert main(["run", str(workflow), "--max-concurrency", "2"]) == 0
    output = capsys.readouterr().out
    assert "read: succeeded" in output
    assert "Workflow succeeded." in output

    report_path = tmp_path / "report.json"
    assert json.loads(report_path.read_text(encoding="utf-8")) == {
        "count": 2,
        "total": 25,
    }


def test_missing_workflow_file_returns_concise_error(tmp_path, capsys):
    missing = tmp_path / "missing.py"

    assert main(["validate", str(missing)]) == 2
    output = capsys.readouterr()
    assert "workflow file not found" in output.err
    assert "Traceback" not in output.err


def test_run_rejects_non_positive_concurrency(capsys):
    with pytest.raises(SystemExit) as error:
        main(["run", str(EXAMPLE), "--max-concurrency", "0"])
    assert error.value.code == 2
    assert "must be greater than or equal to 1" in capsys.readouterr().err


def test_invalid_workflow_returns_nonzero_with_short_error(tmp_path, capsys):
    invalid = tmp_path / "invalid.py"
    invalid.write_text(
        "from pyflow import Task, Workflow\n"
        "def build_workflow():\n"
        "    workflow = Workflow()\n"
        "    workflow.add_task(Task('step', lambda inputs, params: None, dependencies={'missing'}))\n"
        "    return workflow\n",
        encoding="utf-8",
    )

    assert main(["validate", str(invalid)]) == 2
    output = capsys.readouterr()
    assert "Invalid workflow:" in output.err
    assert "unknown task 'missing'" in output.err
    assert "Traceback" not in output.err


def test_failed_workflow_returns_nonzero_and_reports_failed_task(tmp_path, capsys):
    failing = tmp_path / "failing.py"
    failing.write_text(
        "from pyflow import Task, Workflow\n"
        "def build_workflow():\n"
        "    workflow = Workflow()\n"
        "    def fail(inputs, params):\n"
        "        raise ValueError('bad input')\n"
        "    workflow.add_task(Task('broken', fail))\n"
        "    workflow.add_task(Task('dependent', lambda inputs, params: None, dependencies={'broken'}))\n"
        "    return workflow\n",
        encoding="utf-8",
    )

    assert main(["run", str(failing)]) == 1
    output = capsys.readouterr()
    assert "broken: failed" in output.out
    assert "dependent: skipped" in output.out
    assert "Workflow failed: task 'broken': bad input" in output.err
    assert "Traceback" not in output.err
