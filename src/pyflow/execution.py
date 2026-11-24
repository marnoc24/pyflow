import asyncio
import inspect
import math
import time
from collections.abc import Awaitable, Callable

from pyflow.graph import execution_layers, topological_order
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
            state.attempts = 1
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


async def _invoke_task(task, inputs):
    function = task.function
    is_async = inspect.iscoroutinefunction(function) or inspect.iscoroutinefunction(
        getattr(function, "__call__", None)
    )

    if is_async:
        value = function(inputs, task.params)
    else:
        value = await asyncio.to_thread(function, inputs, task.params)

    if inspect.isawaitable(value):
        return await value
    return value


async def async_run(
    workflow: Workflow,
    max_concurrency: int = 4,
    base_delay: float = 0.1,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> RunResult:
    if (
        isinstance(max_concurrency, bool)
        or not isinstance(max_concurrency, int)
        or max_concurrency < 1
    ):
        raise ValueError("max_concurrency must be an integer greater than or equal to 1")
    if (
        isinstance(base_delay, bool)
        or not isinstance(base_delay, (int, float))
        or not math.isfinite(base_delay)
        or base_delay < 0
    ):
        raise ValueError("base_delay must be a non-negative finite number")
    if not callable(sleep):
        raise TypeError("sleep must be callable")

    workflow.validate()
    started_at = time.perf_counter()
    result = RunResult(
        task_states={name: TaskState() for name in workflow.tasks},
    )
    order = topological_order(workflow)
    semaphore = asyncio.Semaphore(max_concurrency)

    async def execute(name):
        task = workflow.tasks[name]
        state = result.task_states[name]
        inputs = {
            dependency: result.outputs[dependency]
            for dependency in task.dependencies
        }

        async with semaphore:
            state.status = TaskStatus.RUNNING
            state.started_at = time.perf_counter()
            try:
                for attempt in range(task.retries + 1):
                    state.attempts = attempt + 1
                    try:
                        invocation = _invoke_task(task, inputs)
                        if task.timeout is None:
                            output = await invocation
                        else:
                            output = await asyncio.wait_for(invocation, task.timeout)
                    except Exception as exc:
                        if attempt == task.retries:
                            state.status = TaskStatus.FAILED
                            state.error = exc
                            return exc
                        await sleep(base_delay * (2 ** attempt))
                    else:
                        state.output = output
                        state.status = TaskStatus.SUCCEEDED
                        return None
            finally:
                state.finished_at = time.perf_counter()
                state.duration = state.finished_at - state.started_at

    try:
        for layer in execution_layers(workflow):
            errors = await asyncio.gather(*(execute(name) for name in layer))

            for name in layer:
                state = result.task_states[name]
                if state.status is TaskStatus.SUCCEEDED:
                    result.outputs[name] = state.output

            failures = [
                (name, error)
                for name, error in zip(layer, errors)
                if error is not None
            ]
            if failures:
                for name in order:
                    if result.task_states[name].status is TaskStatus.PENDING:
                        result.task_states[name].status = TaskStatus.SKIPPED
                result.succeeded = False
                failed_name, original_error = failures[0]
                error = TaskExecutionError(failed_name, original_error)
                error.result = result
                raise error from original_error

        return result
    except asyncio.CancelledError:
        for state in result.task_states.values():
            if state.status in (TaskStatus.PENDING, TaskStatus.RUNNING):
                state.status = TaskStatus.SKIPPED
        raise
    finally:
        result.duration = time.perf_counter() - started_at
