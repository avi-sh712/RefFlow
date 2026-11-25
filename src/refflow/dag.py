from collections.abc import Callable, Iterable
from dataclasses import dataclass
from graphlib import TopologicalSorter


@dataclass(frozen=True, eq=False)
class Task:
    """Handle returned when registering a synchronous Python task."""

    name: str
    action: Callable[[], object]
    retry_safe: bool = False
    fallback: Callable[[], object] | None = None
    ai_hint: str = ""

    def __repr__(self) -> str:
        return f"Task({self.name!r})"


class DAG:
    def __init__(self, name: str):
        self.name = name
        self._tasks: dict[str, Task] = {}
        self._parents: dict[Task, set[Task]] = {}

    def python(self, name: str, action: Callable[[], object], *,
               retry_safe: bool = False, fallback: Callable[[], object] | None = None,
               ai_hint: str = "") -> Task:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("A task needs a nonempty name")
        if name in self._tasks:
            raise ValueError(f"Duplicate task {name!r}")
        if not callable(action):
            raise TypeError(f"Task {name!r} needs a callable")
        if fallback is not None and not callable(fallback):
            raise TypeError("fallback must be callable")
        task = Task(name, action, retry_safe, fallback, ai_hint)
        self._tasks[name] = task
        self._parents[task] = set()
        return task

    def depends(self, task: Task, *, on: Iterable[Task]) -> None:
        parents = set(on)
        for node in (task, *parents):
            if node not in self._parents:
                raise ValueError(f"{node!r} does not belong to DAG {self.name!r}")
        self._parents[task].update(parents)

    def _plan(self) -> list[tuple[Task, frozenset[Task]]]:
        parents = {task: frozenset(nodes) for task, nodes in self._parents.items()}
        order = TopologicalSorter(parents).static_order()
        return [(task, parents[task]) for task in order]

    def validate(self) -> None:
        """Raise graphlib.CycleError if dependencies form a cycle."""
        self._plan()
