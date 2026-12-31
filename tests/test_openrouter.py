import json
import os
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from unittest.mock import patch

from sre.__main__ import main
from sre.assistant import openrouter_model


class OpenRouterConnectionTests(unittest.TestCase):
    def test_live_check_command_uses_synthetic_context_without_opening_database(self):
        output = StringIO()
        with (
            patch.object(sys, "argv", ["sre", "test-openrouter"]),
            patch.dict(os.environ, {"OPENROUTER_API_KEY": "test-key"}, clear=True),
            patch(
                "sre.__main__.openrouter_model",
                return_value={"step": "check_export_rate"},
            ) as request,
            patch("sre.__main__.connect") as connect,
            redirect_stdout(output),
        ):
            main()

        request.assert_called_once_with(
            {"choices": ["check_export_rate"], "evidence": {"connection-test": {}}},
            "openai/gpt-5.4-nano",
        )
        connect.assert_not_called()
        self.assertIn('"step": "check_export_rate"', output.getvalue())
        self.assertIn("OpenRouter connection successful", output.getvalue())

    def test_openrouter_connection_sends_request_and_decodes_response(self):
        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return None

            def read(self, size):
                return (
                    b'{"choices":[{"message":{"content":'
                    b'"{\\"step\\":\\"check_export_rate\\",\\"evidence\\":\\"evt\\"}"}}]}'
                )

        class Opener:
            def open(self, request, timeout):
                self.request = request
                self.timeout = timeout
                return Response()

        opener = Opener()
        debug_output = StringIO()
        with (
            patch.dict(
                os.environ,
                {
                    "OPENROUTER_API_KEY": "test-key",
                    "OPENROUTER_DEBUG_PAYLOAD": "1",
                },
            ),
            patch("sre.assistant.urllib.request.build_opener", return_value=opener),
            redirect_stderr(debug_output),
        ):
            result = openrouter_model(
                {
                    "choices": ["check_export_rate", "check_source_health"],
                    "knowledge": [
                        {
                            "step": "check_export_rate",
                            "hypothesis": "synthetic_export_rate_drop",
                        }
                    ],
                    "episodes": [
                        {
                            "event": "earlier-stall",
                            "finding": {"reason": "generation_stall"},
                        }
                    ],
                    "evidence": {
                        "evt": {"reason": "generation_stall", "severity": "warning"}
                    },
                },
                "openai/gpt-5.4-nano",
            )

        self.assertEqual(result, {"step": "check_export_rate", "evidence": "evt"})
        self.assertEqual(
            opener.request.full_url,
            "https://openrouter.ai/api/v1/chat/completions",
        )
        self.assertEqual(opener.request.get_header("Authorization"), "Bearer test-key")
        self.assertEqual(opener.request.get_header("Content-type"), "application/json")
        self.assertEqual(opener.timeout, 20)
        request_body = json.loads(opener.request.data)
        self.assertEqual(request_body["model"], "openai/gpt-5.4-nano")
        self.assertEqual(request_body["response_format"], {"type": "json_object"})
        self.assertIn("OpenRouter request payload sections:", debug_output.getvalue())
        self.assertIn("--- Knowledge passed to OpenRouter ---", debug_output.getvalue())
        self.assertIn("--- Episodic memory from SQLite ---", debug_output.getvalue())
        self.assertIn("--- Pipeline error / test evidence ---", debug_output.getvalue())
        self.assertIn("synthetic_export_rate_drop", debug_output.getvalue())
        self.assertIn("earlier-stall", debug_output.getvalue())
        self.assertIn("generation_stall", debug_output.getvalue())
        self.assertIn(opener.request.data.decode(), debug_output.getvalue())


@unittest.skipUnless(
    os.environ.get("OPENROUTER_INTEGRATION") == "1"
    and os.environ.get("OPENROUTER_API_KEY"),
    "Set OPENROUTER_INTEGRATION=1 and OPENROUTER_API_KEY to run the live test",
)
class OpenRouterIntegrationTests(unittest.TestCase):
    def test_live_connection_command_reaches_openrouter(self):
        output = StringIO()
        model = os.environ.get("OPENROUTER_MODEL", "openai/gpt-5.4-nano")
        with (
            patch.object(sys, "argv", ["sre", "test-openrouter"]),
            redirect_stdout(output),
        ):
            main()

        self.assertIn(
            f"OpenRouter connection successful (model: {model})",
            output.getvalue(),
        )


if __name__ == "__main__":
    unittest.main()
