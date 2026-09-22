import json
import logging
import sys

import pytest

from procurement_intel.logging_config import JsonFormatter, configure_logging


def _record(msg: str, *, exc: bool = False, **extra: object) -> logging.LogRecord:
    exc_info = None
    if exc:
        try:
            raise ValueError("boom")
        except ValueError:
            exc_info = sys.exc_info()
    record = logging.LogRecord("bpi.test", logging.INFO, __file__, 1, msg, (), exc_info)
    for key, value in extra.items():
        setattr(record, key, value)
    return record


def test_formatter_emits_single_line_json_with_core_fields() -> None:
    line = JsonFormatter().format(_record("hello"))

    assert "\n" not in line
    payload = json.loads(line)
    assert payload["level"] == "INFO"
    assert payload["logger"] == "bpi.test"
    assert payload["message"] == "hello"
    assert payload["timestamp"].endswith("+00:00")


def test_formatter_includes_extra_fields_and_exceptions() -> None:
    payload = json.loads(JsonFormatter().format(_record("failed", exc=True, run_id="r-1")))

    assert payload["run_id"] == "r-1"
    assert "ValueError: boom" in payload["exception"]


def test_configure_logging_installs_single_json_handler(
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = logging.getLogger()
    previous_handlers, previous_level = root.handlers[:], root.level
    try:
        configure_logging("WARNING")

        assert root.level == logging.WARNING
        assert len(root.handlers) == 1
        logging.getLogger("bpi.test").warning("visible")
        logging.getLogger("bpi.test").info("hidden")
    finally:
        root.handlers[:] = previous_handlers
        root.setLevel(previous_level)

    lines = capsys.readouterr().out.splitlines()
    assert [json.loads(line)["message"] for line in lines] == ["visible"]
