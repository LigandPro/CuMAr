from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from cumar.cli import main


class CliForceConfirmationTests(unittest.TestCase):
    def test_force_without_tty_or_yes_is_rejected(self) -> None:
        with patch("sys.stdin.isatty", return_value=False):
            exit_code = main(["ingest", "--config", "pipeline.yaml", "--force"])

        self.assertEqual(exit_code, 2)

    def test_force_prompt_rejects_non_yes_response(self) -> None:
        with (
            patch("sys.stdin.isatty", return_value=True),
            patch("builtins.input", return_value="no"),
        ):
            exit_code = main(["ingest", "--config", "pipeline.yaml", "--force"])

        self.assertEqual(exit_code, 2)

    def test_force_prompt_accepts_yes_response(self) -> None:
        with TemporaryDirectory() as tmpdir:
            log_path = Path(tmpdir) / "run.log"
            with (
                patch("sys.stdin.isatty", return_value=True),
                patch("builtins.input", return_value="yes"),
                patch("cumar.cli.configure_logging", return_value=log_path),
                patch("cumar.cli.redirect_stderr_to_log", return_value=nullcontext()),
                patch("cumar.cli.ingest.run_ingest") as run_ingest,
            ):
                exit_code = main(["ingest", "--config", "pipeline.yaml", "--force"])

        self.assertEqual(exit_code, 0)
        run_ingest.assert_called_once()
        self.assertTrue(run_ingest.call_args.kwargs["force"])

    def test_force_yes_bypasses_prompt(self) -> None:
        with TemporaryDirectory() as tmpdir:
            log_path = Path(tmpdir) / "run.log"
            with (
                patch("builtins.input") as input_mock,
                patch("cumar.cli.configure_logging", return_value=log_path),
                patch("cumar.cli.redirect_stderr_to_log", return_value=nullcontext()),
                patch("cumar.cli.ingest.run_ingest") as run_ingest,
            ):
                exit_code = main(
                    ["ingest", "--config", "pipeline.yaml", "--force", "--yes"]
                )

        self.assertEqual(exit_code, 0)
        input_mock.assert_not_called()
        run_ingest.assert_called_once()

    def test_preflight_command_runs(self) -> None:
        with TemporaryDirectory() as tmpdir:
            log_path = Path(tmpdir) / "run.log"
            with (
                patch("cumar.cli.configure_logging", return_value=log_path),
                patch("cumar.cli.redirect_stderr_to_log", return_value=nullcontext()),
                patch("cumar.cli.preflight.run_preflight") as run_preflight,
            ):
                exit_code = main(["preflight", "--config", "pipeline.yaml"])

        self.assertEqual(exit_code, 0)
        run_preflight.assert_called_once()


if __name__ == "__main__":
    unittest.main()
