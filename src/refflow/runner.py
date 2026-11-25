from dataclasses import dataclass
from inspect import isawaitable, iscoroutine, isgenerator, isasyncgen
from uuid import uuid4

from .agent import Advice, RecoveryAgent
from .dag import DAG, Task


@dataclass(frozen=True)
class TaskResult:
    state: str
    error: str | None = None
    advice: Advice | None = None
    agent_error: str | None = None
    first_error: str | None = None
    attempts: int = 1


@dataclass
class RunResult:
    run_id: str
    state: str
    tasks: dict[str, TaskResult]


class LocalRunner:
    """Execute a snapshot of a DAG sequentially in the calling process."""

    def __init__(self, agent: RecoveryAgent | None = None):
        self.agent = agent

    @staticmethod
    def _call(action):
        value = action()
        if iscoroutine(value) or isgenerator(value):
            value.close()
            raise TypeError("Tasks must complete synchronously")
        if isawaitable(value) or isasyncgen(value):
            raise TypeError("Tasks must complete synchronously")

    def _recover(self, task: Task, exc: Exception) -> TaskResult:
        error = f"{type(exc).__name__}: {exc}"
        if self.agent is None:
            return TaskResult("failed", error)
        try:
            advice = self.agent.decide(task, exc)
        except Exception as issue:
            return TaskResult("failed", error, agent_error=str(issue))

        if advice.action == "retry" and task.retry_safe:
            action = task.action
        elif advice.action == "fallback" and task.fallback is not None:
            action = task.fallback
        else:
            return TaskResult("failed", error, advice)
        try:
            self._call(action)
        except Exception as issue:
            return TaskResult("failed", f"{type(issue).__name__}: {issue}", advice,
                              first_error=error, attempts=2)
        return TaskResult("succeeded", advice=advice, first_error=error, attempts=2)

    def run(self, dag: DAG) -> RunResult:
        plan = dag._plan()
        results: dict[str, TaskResult] = {}
        for task, parents in plan:
            if any(results[parent.name].state != "succeeded" for parent in parents):
                results[task.name] = TaskResult("blocked", attempts=0)
                continue

            try:
                self._call(task.action)
            except Exception as exc:
                results[task.name] = self._recover(task, exc)
            else:
                results[task.name] = TaskResult("succeeded")

        failed = any(result.state == "failed" for result in results.values())
        return RunResult(uuid4().hex, "failed" if failed else "succeeded", results)
