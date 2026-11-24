from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Any, Mapping
import copy
import math


class WorkflowValidationError(Exception):
    pass


class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class TaskState:
    status: TaskStatus = TaskStatus.PENDING
    output: Any = None
    error: BaseException | None = None
    attempts: int = 0
    started_at: float | None = None
    finished_at: float | None = None
    duration: float | None = None


@dataclass
class RunResult:
    outputs: dict[str, Any] = field(default_factory=dict)
    task_states: dict[str, TaskState] = field(default_factory=dict)
    succeeded: bool = True
    duration: float = 0.0

    def report(self) -> str:
        lines = ["Workflow execution report"]
        for name, state in self.task_states.items():
            duration = "n/a" if state.duration is None else f"{state.duration:.6f}s"
            lines.append(
                f"{name}: {state.status.value} "
                f"(attempts={state.attempts}, {duration})"
            )
            if state.error is not None:
                lines.append(
                    f"  error: {type(state.error).__name__}: {state.error}"
                )
        lines.append(f"total: {self.duration:.6f}s")
        return "\n".join(lines)


@dataclass
class Task:
    name: str
    function: Callable[[Mapping[str, Any], Mapping[str, Any]], Any]
    dependencies: frozenset[str] = field(default_factory=frozenset)
    params: Mapping[str, Any] = field(default_factory=dict)
    description: str | None = None
    retries: int = 0
    timeout: float | None = None

    def __post_init__(self):
        if not self.name or not self.name.strip():
            raise ValueError("Task name cannot be empty")

        if not callable(self.function):
            raise TypeError("Function must be callable")

        self.dependencies = frozenset(self.dependencies)
        if self.name in self.dependencies:
            raise ValueError("Task cannot depend on itself")

        if (
            isinstance(self.retries, bool)
            or not isinstance(self.retries, int)
            or self.retries < 0
        ):
            raise ValueError("Retries must be a non-negative integer")

        if self.timeout is not None and (
            isinstance(self.timeout, bool)
            or not isinstance(self.timeout, (int, float))
            or not math.isfinite(self.timeout)
            or self.timeout <= 0
        ):
            raise ValueError("Timeout must be a positive finite number or None")

        self.params = copy.deepcopy(dict(self.params))


class Workflow:
    def __init__(self):
        self.tasks: dict[str, Task] = {}

    def add_task(self, task: Task):
        if not isinstance(task, Task):
            raise TypeError("Expected Task object")
        if task.name in self.tasks:
            raise WorkflowValidationError(f"Task '{task.name}' already exists in workflow")
        self.tasks[task.name] = task

    def validate(self):
        for task in self.tasks.values():
            for dep in task.dependencies:
                if dep not in self.tasks:
                    raise WorkflowValidationError(f"Task '{task.name}' depends on unknown task '{dep}'")

        from pyflow.graph import topological_order
        topological_order(self)