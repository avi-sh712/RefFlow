from graphlib import CycleError
import unittest

from refflow import DAG, LocalRunner


class RunnerTests(unittest.TestCase):
    def test_diamond_runs_once_per_task_per_run(self):
        dag = DAG("diamond")
        calls = []
        root, left, right, join = [
            dag.python(name, lambda n=name: calls.append(n)) for name in "abcd"
        ]
        dag.depends(left, on=[root])
        dag.depends(right, on=[root])
        dag.depends(join, on=[left, right])
        runner = LocalRunner()
        ids = set()
        for _ in range(2):
            calls.clear()
            run = runner.run(dag)
            ids.add(run.run_id)
            self.assertEqual(run.state, "succeeded")
            self.assertEqual(calls[0], "a")
            self.assertCountEqual(calls[1:-1], ["b", "c"])
            self.assertEqual(calls[-1], "d")
        self.assertEqual(len(ids), 2)

    def test_cycle_runs_nothing(self):
        dag = DAG("cycle")
        calls = []
        dag.python("independent", lambda: calls.append(1))
        task = dag.python("loop", lambda: calls.append(2))
        dag.depends(task, on=[task])
        with self.assertRaises(CycleError):
            LocalRunner().run(dag)
        self.assertEqual(calls, [])

    def test_failure_blocks_only_descendants(self):
        dag = DAG("partial")
        bad = dag.python("bad", lambda: int("invalid"))
        calls = []
        child = dag.python("child", lambda: calls.append("child"))
        leaf = dag.python("leaf", lambda: calls.append("leaf"))
        dag.python("independent", lambda: calls.append("ok"))
        dag.depends(child, on=[bad])
        dag.depends(leaf, on=[child])
        run = LocalRunner().run(dag)
        self.assertEqual(run.state, "failed")
        self.assertIn("ValueError", run.tasks["bad"].error)
        self.assertEqual(run.tasks["leaf"].state, "blocked")
        self.assertEqual(run.tasks["child"].state, "blocked")
        self.assertEqual(calls, ["ok"])

    def test_duplicate_and_foreign_tasks(self):
        dag = DAG("one")
        task = dag.python("task", list)
        other = DAG("two").python("task", list)
        with self.assertRaises(ValueError):
            dag.python("task", list)
        with self.assertRaises(ValueError):
            dag.depends(task, on=[other])

    def test_async_task_cannot_report_success(self):
        async def action():
            return 1

        dag = DAG("async")
        dag.python("async", action)
        run = LocalRunner().run(dag)
        self.assertEqual(run.tasks["async"].state, "failed")
