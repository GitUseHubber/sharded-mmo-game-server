"""Logging shared by the leader and the followers.

Every process logs to stdout, one line per event, tagged with the node that wrote it, so the
output of several terminals can be told apart and lined up by timestamp:

    12:00:01.234 INFO    [follower f1] new player f1-1 placed at (3, 5)

The level defaults to INFO. Set the LOG_LEVEL environment variable to DEBUG to also see
heartbeats, individual moves and other high-frequency events, or to WARNING to see only problems.
"""
import logging
import os
import sys


def setup_logging(node):
    """Send this process's log records to stdout, tagged with `node` (e.g. "leader")."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter(
        f"%(asctime)s.%(msecs)03d %(levelname)-7s [{node.replace('%', '%%')}] %(message)s",
        datefmt="%H:%M:%S"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(os.environ.get("LOG_LEVEL", "INFO").upper())
    # The websockets library logs every frame at DEBUG: only let its warnings and errors through.
    logging.getLogger("websockets").setLevel(logging.WARNING)


def get_logger(name):
    return logging.getLogger(name)


def describe(exc):
    """A one-line description of an exception, e.g. "TimeoutError" or "OSError: <message>"."""
    text = str(exc)
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__
