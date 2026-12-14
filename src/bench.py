"""Measure latency and throughput of a running cluster from the client side.

Usage: python3 bench.py <node host:port> [clients]   e.g. python3 bench.py 127.0.0.1:8080 10
Any node works: a node that is not the leader answers "not_leader" and the benchmark asks the leader.

1. Join latency: time from asking a server where to play until the 'welcome' message.
2. Move latency: time from sending a move until the server's update shows the new position.
3. Handoff latency: time from a move across a zone border into another server's zone until the
   new server has welcomed the client (includes the RPC, the redirect and the reconnection).
4. Throughput: several clients send moves as fast as possible for 5 s; counts applied moves.
"""
import asyncio
import json
import statistics
import sys
import time
import websockets as ws


async def join(addr):
    """Join the game; returns (connection, player id, position, seconds taken)."""
    start = time.perf_counter()
    while True:
        async with ws.connect(f"ws://{addr}") as w:
            await w.send(json.dumps({"type": "join"}))
            reply = json.loads(await w.recv())
        if reply["type"] == "join_ok":
            url = reply["url"]
            break
        addr = reply["leader"]  # not_leader: ask the leader it names
    conn = await ws.connect(url)
    await conn.send(json.dumps({"type": "hello", "token": None}))
    welcome = json.loads(await conn.recv())
    took = time.perf_counter() - start
    pid = welcome["id"]
    while True:  # wait for the first state that contains us
        msg = json.loads(await conn.recv())
        if msg["type"] == "state" and pid in msg["players"]:
            p = msg["players"][pid]
            return conn, pid, (p["x"], p["y"]), took


async def move_and_wait(conn, pid, direction, pos):
    """Send one move; return ('move', conn, new_pos, seconds) or ('handoff', ...) or ('blocked', ...)."""
    start = time.perf_counter()
    await conn.send(json.dumps({"type": "move", "dir": direction}))
    try:
        while True:
            msg = json.loads(await asyncio.wait_for(conn.recv(), 0.5))
            if msg["type"] == "state" and pid in msg["players"]:
                p = msg["players"][pid]
                if (p["x"], p["y"]) != pos:
                    return "move", conn, (p["x"], p["y"]), time.perf_counter() - start
            elif msg["type"] == "redirect":
                await conn.close()
                conn = await ws.connect(msg["url"])
                await conn.send(json.dumps({"type": "hello", "token": msg["token"]}))
                await conn.recv()  # welcome from the new server
                took = time.perf_counter() - start
                while True:
                    m = json.loads(await conn.recv())
                    if m["type"] == "state" and pid in m["players"]:
                        p = m["players"][pid]
                        return "handoff", conn, (p["x"], p["y"]), took
    except asyncio.TimeoutError:
        return "blocked", conn, pos, None


def summary(name, values):
    ms = sorted(v * 1000 for v in values)
    if not ms:
        print(f"{name}: no samples")
        return
    p95 = ms[min(len(ms) - 1, int(len(ms) * 0.95))]
    print(f"{name}: n={len(ms)}, median {statistics.median(ms):.1f} ms, 95th percentile {p95:.1f} ms, max {ms[-1]:.1f} ms")


async def walker(addr, moves, joins, handoffs):
    """One client: join, then walk back and forth across the whole map."""
    conn, pid, pos, took = await join(addr)
    joins.append(took)
    direction = "right"
    for _ in range(120):
        if pos[0] == 15:
            direction = "left"
        elif pos[0] == 0:
            direction = "right"
        kind, conn, new_pos, took = await move_and_wait(conn, pid, direction, pos)
        if kind == "move":
            moves.append(took)
        elif kind == "handoff":
            handoffs.append(took)
        else:  # blocked by another player: step down a row instead
            kind, conn, new_pos, took = await move_and_wait(conn, pid, "down" if pos[1] < 15 else "up", pos)
        pos = new_pos
    await conn.close()


async def flooder(addr, counter, stop):
    """One client sending moves inside its zone as fast as the server confirms them."""
    conn, pid, pos, _ = await join(addr)
    direction = "right" if pos[0] % 4 < 3 else "left"
    while time.perf_counter() < stop:
        kind, conn, pos, _ = await move_and_wait(conn, pid, direction, pos)
        if kind == "move":
            counter[0] += 1
        direction = "right" if direction == "left" else "left"
    await conn.close()


async def main(addr, clients):
    moves, joins, handoffs = [], [], []
    await asyncio.gather(*(walker(addr, moves, joins, handoffs) for _ in range(clients)))
    summary("join latency", joins)
    summary("move latency", moves)
    summary("handoff latency", handoffs)

    counter, seconds = [0], 5.0
    stop = time.perf_counter() + seconds
    await asyncio.gather(*(flooder(addr, counter, stop) for _ in range(clients)))
    print(f"throughput: {counter[0] / seconds:.0f} applied moves per second with {clients} clients")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 5))
