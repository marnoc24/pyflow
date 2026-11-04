import time

from pyflow.graph import topological_order
from pyflow.models import RunResult, TaskState, TaskStatus, Workflow


class TaskExecutionError(Exception):
    def __init__(self, task_name: str, original_error: Exception):
        self.task_name = task_name
        self.original_error = original_error
        self.result = None
        super().__init__(f"Task '{task_name}' failed: {original_error}")


def run(workflow: Workflow) -> RunResult:
    workflow.validate()
    started_at = time.perf_counter()
    result = RunResult(
        task_states={name: TaskState() for name in workflow.tasks},
    )
    order = topological_order(workflow)

    try:
        for index, name in enumerate(order):
            task = workflow.tasks[name]
            state = result.task_states[name]
            state.status = TaskStatus.RUNNING
            state.started_at = time.perf_counter()
            inputs = {
                dependency: result.outputs[dependency]
                for dependency in task.dependencies
            }
            try:
                state.output = task.function(inputs, task.params)
            except Exception as exc:
                state.status = TaskStatus.FAILED
                state.error = exc
                raise TaskExecutionError(name, exc) from exc
            finally:
                state.finished_at = time.perf_counter()
                state.duration = state.finished_at - state.started_at

            result.outputs[name] = state.output
            state.status = TaskStatus.SUCCEEDED

        result.succeeded = True
    except TaskExecutionError as exc:
        for skipped_name in order[index + 1:]:
            result.task_states[skipped_name].status = TaskStatus.SKIPPED
        result.succeeded = False
        exc.result = result
        raise
    finally:
        result.duration = time.perf_counter() - started_at

    return result
