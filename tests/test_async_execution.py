import asyncio
import threading

import pytest

from pyflow import Task, TaskExecutionError, TaskStatus, Workflow, async_run


def test_async_run_handles_sync_async_and_awaitable_callables():
    workflow = Workflow()
    released = threading.Event()
    timed_out = []

    def sync_task(inputs, params):
        if not released.wait(timeout=1):
            timed_out.append(True)
        return "sync"

    class WrappedAsync:
        def __call__(self, inputs, params):
            async def result():
                await asyncio.sleep(0)
                return inputs["sync"] + "-async"

            return result()

    workflow.add_task(Task("sync", sync_task))
    workflow.add_task(Task("async", WrappedAsync(), dependencies={"sync"}))

    async def release_sync_task():
        await asyncio.sleep(0.01)
        released.set()

    async def run_with_release():
        result, _ = await asyncio.gather(
            async_run(workflow),
            release_sync_task(),
        )
        return result

    result = asyncio.run(run_with_release())

    assert not timed_out
    assert result.outputs == {"sync": "sync", "async": "sync-async"}


def test_async_run_limits_concurrency_and_waits_for_dependencies():
    workflow = Workflow()
    active = 0
    maximum_active = 0
    completed = 0

    async def independent(inputs, params):
        nonlocal active, maximum_active, completed
        active += 1
        maximum_active = max(maximum_active, active)
        await asyncio.sleep(0.01)
        active -= 1
        completed += 1
        return params["value"]

    async def dependent(inputs, params):
        assert completed == 5
        return sum(inputs.values())

    for index in range(5):
        workflow.add_task(
            Task(f"root-{index}", independent, params={"value": index})
        )
    workflow.add_task(
        Task(
            "dependent",
            dependent,
            dependencies={f"root-{index}" for index in range(5)},
        )
    )

    result = asyncio.run(async_run(workflow, max_concurrency=2))

    assert maximum_active == 2
    assert result.outputs["dependent"] == 10


def test_async_run_retries_with_exponential_backoff_and_reports_attempts():
    workflow = Workflow()
    calls = 0
    delays = []

    async def flaky(inputs, params):
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ValueError("try again")
        return "done"

    async def record_sleep(delay):
        delays.append(delay)

    workflow.add_task(Task("flaky", flaky, retries=2))
    result = asyncio.run(async_run(workflow, base_delay=0.25, sleep=record_sleep))

    assert result.outputs["flaky"] == "done"
    assert result.task_states["flaky"].attempts == 3
    assert delays == [0.25, 0.5]
    assert "attempts=3" in result.report()


def test_async_run_timeout_retries_then_skips_dependent_task():
    workflow = Workflow()
    independent_finished = []

    async def too_slow(inputs, params):
        await asyncio.sleep(1)

    async def independent(inputs, params):
        independent_finished.append(True)
        return "finished"

    workflow.add_task(Task("slow", too_slow, retries=1, timeout=0.01))
    workflow.add_task(Task("independent", independent))
    workflow.add_task(
        Task("dependent", lambda inputs, params: None, dependencies={"slow"})
    )

    with pytest.raises(TaskExecutionError) as error:
        asyncio.run(async_run(workflow, base_delay=0))

    result = error.value.result
    assert error.value.task_name == "slow"
    assert isinstance(result.task_states["slow"].error, TimeoutError)
    assert result.task_states["slow"].attempts == 2
    assert result.task_states["dependent"].status is TaskStatus.SKIPPED
    assert independent_finished == [True]
    assert result.task_states["independent"].status is TaskStatus.SUCCEEDED
    assert "TimeoutError" in result.report()


def test_async_run_cancellation_is_propagated():
    workflow = Workflow()
    started = asyncio.Event()
    finished = asyncio.Event()

    async def blocked(inputs, params):
        started.set()
        try:
            await finished.wait()
        finally:
            finished.set()

    workflow.add_task(Task("blocked", blocked))

    async def cancel_run():
        execution = asyncio.create_task(async_run(workflow))
        await started.wait()
        execution.cancel()
        with pytest.raises(asyncio.CancelledError):
            await execution

    asyncio.run(cancel_run())


def test_async_run_rejects_invalid_concurrency():
    with pytest.raises(ValueError):
        asyncio.run(async_run(Workflow(), max_concurrency=0))


def test_task_rejects_invalid_retry_and_timeout_values():
    function = lambda inputs, params: None
    with pytest.raises(ValueError):
        Task("bad-retries", function, retries=-1)
    with pytest.raises(ValueError):
        Task("bad-timeout", function, timeout=0)
