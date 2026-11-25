import json
import os
import unittest
from unittest.mock import Mock, patch

from refflow import Advice, DAG, LocalRunner, RecoveryAgent


class AgentTests(unittest.TestCase):
    def setUp(self):
        self.dag = DAG("jobs")
        self.work = Mock(side_effect=TimeoutError("private input"))
        self.agent = Mock(spec=RecoveryAgent)

    def test_fallback_unblocks_child(self):
        backup, child = Mock(), Mock()
        job = self.dag.python("job", self.work, fallback=backup)
        self.dag.depends(self.dag.python("child", child), on=[job])
        self.agent.decide.return_value = Advice("fallback", "Use the cached file")
        run = LocalRunner(self.agent).run(self.dag)
        self.assertEqual(run.state, "succeeded")
        self.assertEqual(run.tasks["job"].attempts, 2)
        self.assertIn("TimeoutError", run.tasks["job"].first_error)
        backup.assert_called_once_with()
        child.assert_called_once_with()

    def test_retry_stops_after_second_failure(self):
        self.dag.python("job", self.work, retry_safe=True)
        self.agent.decide.return_value = Advice("retry", "Try once more")
        result = LocalRunner(self.agent).run(self.dag).tasks["job"]
        self.assertEqual(result.state, "failed")
        self.assertEqual(self.work.call_count, 2)
        self.agent.decide.assert_called_once()

    def test_retry_requires_permission(self):
        self.dag.python("job", self.work)
        self.agent.decide.return_value = Advice("retry", "Try once more")
        result = LocalRunner(self.agent).run(self.dag).tasks["job"]
        self.assertEqual(result.state, "failed")
        self.work.assert_called_once_with()

    @patch.dict(os.environ, {}, clear=True)
    def test_missing_key_preserves_failure(self):
        self.dag.python("job", self.work)
        result = LocalRunner(RecoveryAgent()).run(self.dag).tasks["job"]
        self.assertIn("OPENAI_API_KEY", result.agent_error)
        self.assertIn("TimeoutError", result.error)

    @patch.dict(os.environ, {"OPENAI_API_KEY": "dummy", "REFFLOW_AI_MODEL": "test"})
    @patch("refflow.agent.HTTPSConnection")
    def test_provider_contract(self, connect):
        self.dag.python("job", self.work)
        response = connect.return_value.getresponse.return_value
        response.status = 200
        for action in ("suggest", "fallback"):
            decision = json.dumps({"action": action, "fix": "Check the timeout"})
            response.read.return_value = json.dumps({
                "choices": [{"message": {"content": decision}}]
            }).encode()
            result = LocalRunner(RecoveryAgent()).run(self.dag).tasks["job"]
            if action == "suggest":
                self.assertEqual(result.advice, Advice(action, "Check the timeout"))
            else:
                self.assertIn("invalid recovery decision", result.agent_error)
        body = connect.return_value.request.call_args.args[2]
        self.assertNotIn("private input", body)
        self.assertNotIn("dummy", body)
