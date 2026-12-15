import subprocess
import sys


def _log_with_bad_format_args(logger_name: str) -> subprocess.CompletedProcess:
    # A format/args mismatch raises inside Handler.emit(), which goes
    # through handleError() just like an encoding error would.
    script = (
        "import logging\n"
        "import copernicusmarine\n"
        f"logging.getLogger({logger_name!r}).info('%s %s', 'only-one')\n"
    )
    return subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
    )


class TestLogger:
    def test_describe_logger_error_exits_non_zero(self):
        output = _log_with_bad_format_args("copernicusmarine_describe_logger")
        assert output.returncode == 1
        assert "--- Logging error ---" in output.stderr

    def test_blank_logger_error_does_not_exit(self):
        output = _log_with_bad_format_args("copernicusmarine_blank_logger")
        assert output.returncode == 0
        assert "--- Logging error ---" in output.stderr
