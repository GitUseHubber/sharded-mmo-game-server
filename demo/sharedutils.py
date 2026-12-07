import argparse
import asyncio
import json
import websockets as ws
from logutils import describe, get_logger

log = get_logger("sharedutils")

WIDTH = 16
HEIGHT = 16
SHARDS = 4
HEARTBEAT_INTERVAL = 1.0
FOLL_LEASE = 4.0
LEAD_LEASE = 5.0
TRANSFER_TIMEOUT = 2.0
DOT_TIMEOUT = 5.0

DIRS = {"up": (0, -1), "down": (0, 1), "left": (-1, 0), "right": (1, 0)}
LEADER = "127.0.0.1:8080"

def shard_of(x):
    return x*SHARDS//WIDTH

async def make_request(addr, msg, timeout):
    log.debug("sending %s request to %s", msg["type"], addr)
    try:
        async with asyncio.timeout(timeout):
            async with ws.connect(f"ws://{addr}") as w:
                await w.send(json.dumps(msg))
                reply = json.loads(await w.recv())
    except Exception as e:
        log.warning("%s request to %s failed: %s", msg["type"], addr, describe(e))
        raise
    log.debug("%s request to %s answered: %s", msg["type"], addr, reply)
    return reply