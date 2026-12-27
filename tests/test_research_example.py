import os
import runpy
import unittest
from pathlib import Path
from unittest.mock import patch

from piton import Resume, StepContext

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "ai_research_agent.py"


class ResearchDemoTest(unittest.TestCase):
    def test_simulated_research_and_approval(self):
        with (
            patch.dict(
                os.environ, OPENAI_API_KEY="dummy", OPENAI_BASE_URL="https://example.invalid"
            ),
            patch("urllib.request.urlopen", side_effect=AssertionError("unexpected model request")),
            patch("socket.create_connection", side_effect=AssertionError("unexpected network I/O")),
            patch("time.sleep"),
            patch("builtins.print"),
        ):
            workflow = runpy.run_path(str(EXAMPLE))["build_workflow"]()
            steps = {step.name: step for step in workflow.steps}
            outputs = {}

            def execute(name, **kwargs):
                ctx = StepContext(
                    workflow_id="run",
                    workflow_type=workflow.type,
                    workflow_key="opaque",
                    step_name=name,
                    attempt=1,
                    input={"topic": "Recovery"},
                    output=outputs,
                    **kwargs,
                )
                return steps[name].activity(ctx)

            outputs["plan_research"] = execute("plan_research")
            review = "review_and_publish"
            self.assertCountEqual(
                steps[review].depends_on, ["search_internal_docs", "search_external_web"]
            )
            for name in steps[review].depends_on:
                self.assertEqual(steps[name].depends_on, ["plan_research"])
                outputs[name] = execute(name)
            wait = execute(review)
            self.assertEqual(wait.signal_type, "agent_approval")
            self.assertEqual(wait.wait_key, "opaque")
            draft = wait.checkpoint["draft"]
            self.assertIn("Recovery", draft)
            for name in steps[review].depends_on:
                self.assertIn(outputs[name]["hits"][0], draft)
            outputs.clear()
            for approved in (True, False):
                result = execute(
                    review,
                    checkpoint=wait.checkpoint,
                    resume=Resume(kind="signal", payload={"approved": approved}),
                )
                self.assertIs(result["published"], approved)
                if approved:
                    self.assertEqual(result["report"], draft)
