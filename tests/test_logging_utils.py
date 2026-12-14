"""Tests for logging_utils.py."""

import logging

from streamhouse_retail.logging_utils import get_logger, setup_logging


def test_setup_logging_idempotent():
    setup_logging("DEBUG")
    setup_logging("WARNING")
    assert logging.getLogger().level == logging.WARNING
    own = [h for h in logging.getLogger().handlers if type(h) is logging.StreamHandler]
    assert len(own) == 1
    assert get_logger("x").name == "x"
