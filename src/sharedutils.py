import argparse
import asyncio
import json
import os
import websockets as ws
from logutils import describe, get_logger

log = get_logger("sharedutils")

WIDTH = 16
HEIGHT = 16
ZONE_COLS = 4   # zones across the map
ZONE_ROWS = 4   # zones down the map
SHARDS = ZONE_COLS * ZONE_ROWS   # 16 zones in a 4 x 4 grid, numbered row by row
HEARTBEAT_INTERVAL = 1.0
FOLL_LEASE = 4.0
LEAD_LEASE = 5.0
TRANSFER_TIMEOUT = 2.0
DOT_TIMEOUT = 5.0
ELECTION_TIMEOUT = 1.0
COORDINATOR_TIMEOUT = 2.0 # election triggered if leader silent for this long. Leader crash raises ConnectionClosed which immediately triggers a new election.

DIRS = {"up": (0, -1), "down": (0, 1), "left": (-1, 0), "right": (1, 0)}
# Leader address. Set the LEADER environment variable when the nodes run on different machines,
# e.g. LEADER=svm-11.cs.helsinki.fi:51200
#LEADER = os.environ.get("LEADER", "127.0.0.1:8080")

#NODE ADDRESSES AND PORTS
NODES = {
    "a":"127.0.0.1:8080",
    "b":"127.0.0.1:8081",
    "c":"127.0.0.1:8082",
    "d":"127.0.0.1:8083",
    "e":"127.0.0.1:8084",
    "f":"127.0.0.1:8085"
}


# Zone (shard) number of cell (x, y). Zones are numbered row by row:
#    0  1  2  3
#    4  5  6  7
#    8  9 10 11
#   12 13 14 15
def shard_of(x, y):
    return (y * ZONE_ROWS // HEIGHT) * ZONE_COLS + x * ZONE_COLS // WIDTH

async def make_request(addr, msg, timeout):
    log.debug("sending %s request to %s", msg["type"], addr)

    async def exchange():
        async with ws.connect(f"ws://{addr}") as w:
            await w.send(json.dumps(msg))
            return json.loads(await w.recv())

    try:
        # wait_for instead of asyncio.timeout so this also runs on Python 3.9/3.10
        reply = await asyncio.wait_for(exchange(), timeout)
    except Exception as e:
        log.warning("%s request to %s failed: %s", msg["type"], addr, describe(e))
        return None
    log.debug("%s request to %s answered: %s", msg["type"], addr, reply)
    return reply
