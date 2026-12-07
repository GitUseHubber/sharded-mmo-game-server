import asyncio
import json
import random
import sys
import time
import websockets as ws
from sharedutils import *
from logutils import describe, get_logger, setup_logging

log = get_logger("follower")

class Foll_con:
    async def run(self, foll):
        while True:
            try:
                async with ws.connect(f"ws://{self.addr}") as w:
                    self.ws = w
                    log.info("connected to peer at %s", self.addr)
                    await w.send(foll.state_msg())
                    await w.wait_closed()
                log.info("connection to peer at %s closed; reconnecting", self.addr)
            except (OSError, ws.ConnectionClosed) as e:
                log.debug("peer at %s unreachable (%s); retrying", self.addr, describe(e))
            self.ws = None
            await asyncio.sleep(1.0)

    def __init__(self, foll, addr):
        self.addr = addr
        self.ws = None
        self.task = asyncio.create_task(self.run(foll))

class Follower:
    def __init__(self, id, addr):
        self.id = id
        self.addr = addr
        self.leader = None

        self.epoch = 0
        self.owners = SHARDS * [None]
        self.expires = 0.0
        self.lease_was_valid = False  # only used to log lease changes

        self.players = {}
        self.clients = {}
        self.inflight = set()
        self.arrivals = {}
        self.last_plr = 0
        self.last_token = 0

        self.others = {}
        self.remote = {}

    def is_valid_lease(self):
        return time.monotonic() < self.expires

    # fetch owner of given column
    def find_owner(self, x):
        return self.owners[shard_of(x)] if 0 <= x < WIDTH else None

    def is_space_empty(self, x, y):
                return (self.is_valid_lease() and self.find_owner(x) == self.id and 0 <= y < HEIGHT
                    and all((p["x"], p["y"]) != (x, y) for p in self.players.values()))

    def state_msg(self):
        return json.dumps({"type": "shard_state", "id": self.id, "players": self.players})

    # Share dot movements with other followers and redraw grid
    def moves(self):
        ws.broadcast([p.ws for p in self.others.values() if p.ws], self.state_msg())
        self.draw()

    def draw(self):
        view = {pid: dot for dots in self.remote.values() for pid, dot in dots.items()}
        view.update(self.players)
        ws.broadcast(self.clients.values(), json.dumps({"type": "state", "players": view}))

    def drop_player(self, pid):
        del self.players[pid]
        w = self.clients.pop(pid, None)
        if w:
            asyncio.create_task(w.close())

    async def handle_incoming(self, w):
        try:
            async for c in w:
                msg = json.loads(c)
                if msg["type"] == "hello":
                        await self.serve(w, msg["token"])
                elif msg["type"] == "shard_state":
                    log.debug("state update from peer %s: %d players", msg["id"], len(msg["players"]))
                    self.remote[msg["id"]] = msg["players"]
                    self.draw()
                elif msg["type"] == "handoff":
                    await w.send(json.dumps(self.receive_transfer(msg)))
                elif msg["type"] == "release":
                    await w.send(json.dumps({"ok": self.release(msg["shard"])}))
                else:
                    log.warning("ignored message of unknown type %r", msg["type"])
        except ws.ConnectionClosed:
            pass  # peer or client went away; nothing to clean up here

    async def serve(self, w, token):
        if token:
            pid = self.arrivals.pop(token, None)
            if pid not in self.players:
                 log.warning("client presented an unknown or expired handoff token %s: closing", token)
                 await w.close()
                 return
            log.info("player %s arrived via handoff (token %s)", pid, token)
        else:
            cells = [(x,y) for x in range(WIDTH) for y in range(HEIGHT) if self.is_space_empty(x,y)]
            if not cells:
                log.warning("turned a new player away: no free cell in my shards (or no valid lease)")
                await w.close()
                return
            self.last_plr+=1
            pid = f"{self.id}-{self.last_plr}"
            x, y = random.choice(cells)
            self.players[pid] = {"x": x, "y": y}
            log.info("new player %s placed at (%d, %d)", pid, x, y)
        self.clients[pid]=w
        try:
            await w.send(json.dumps({"type": "welcome", "id": pid, "width": WIDTH, "height": HEIGHT}))
            self.moves()
            async for raw in w:
                self.move(pid, json.loads(raw)["dir"])
        finally:
            log.info("connection of player %s closed", pid)
            if self.clients.get(pid) is w:
                del self.clients[pid]
                if pid in self.players and pid not in self.inflight:
                    del self.players[pid]
                    log.info("removed player %s", pid)
                    self.moves()

    def move(self, pid, direction):
        dot = self.players.get(pid)
        if not dot or pid in self.inflight or not self.is_valid_lease():
            log.debug("ignored move %s of player %s (not here, handoff in progress, or no valid lease)", direction, pid)
            return
        dx, dy = DIRS[direction]
        x, y = dot["x"] + dx, dot["y"] + dy
        owner = self.find_owner(x)
        if self.is_space_empty(x, y):
            dot["x"], dot["y"] = x, y
            log.debug("player %s moved %s to (%d, %d)", pid, direction, x, y)
            self.moves()
        elif owner in self.others and 0 <= y < HEIGHT:
            log.info("player %s is moving to (%d, %d) in shard %d of follower %s: starting handoff",
                     pid, x, y, shard_of(x), owner)
            self.inflight.add(pid)
            asyncio.create_task(self.transfer(pid, self.others[owner].addr, {"id": pid, "x": x, "y": y}))
        else:
            log.debug("player %s cannot move %s to (%d, %d): blocked", pid, direction, x, y)

    async def transfer(self, pid, peer_addr, player):
        reply = await make_request(peer_addr, {"type": "handoff", "epoch": self.epoch, "player": player}, TRANSFER_TIMEOUT)
        self.inflight.discard(pid)
        if pid not in self.players:
            log.info("player %s was removed here during its handoff to %s", pid, peer_addr)
            return
        w = self.clients.get(pid)
        if reply and reply["ok"]:
            del self.players[pid]
            self.clients.pop(pid, None)
            log.info("handed player %s off to %s; redirecting its client (token %s)", pid, peer_addr, reply["token"])
            self.moves()
            if w:
                await w.send(json.dumps({"type": "redirect", "url": reply["url"], "token": reply["token"]}))
                await w.close()
        elif not w:
            del self.players[pid]
            log.info("handoff of player %s to %s rejected and its client is gone: removed player", pid, peer_addr)
            self.moves()
        else:
            dot = self.players[pid]
            log.info("handoff of player %s to %s rejected: player stays at (%d, %d)", pid, peer_addr, dot["x"], dot["y"])

    def receive_transfer(self, msg):
        dot = msg["player"]
        if msg["epoch"] > self.epoch or dot["id"] in self.players or not self.is_space_empty(dot["x"], dot["y"]):
            log.info("rejected handoff of player %s to (%d, %d): %s", dot["id"], dot["x"], dot["y"],
                     "sender has a newer shard map" if msg["epoch"] > self.epoch
                     else "player is already here" if dot["id"] in self.players
                     else "cell is occupied, not in my shards, or I have no valid lease")
            return {"ok": False}
        self.players[dot["id"]] = {"x": dot["x"], "y": dot["y"]}
        
        self.last_token += 1
        self.arrivals[self.last_token] = dot["id"]
        asyncio.get_running_loop().call_later(TRANSFER_TIMEOUT, self.expire_arrival, self.last_token)
        log.info("accepted handoff of player %s at (%d, %d); waiting for its client (token %d)",
                 dot["id"], dot["x"], dot["y"], self.last_token)
        self.moves()
        return {"ok": True, "token": self.last_token, "url": f"ws://{self.addr}"}

    def expire_arrival(self, token):
        pid = self.arrivals.pop(token, None)
        if pid in self.players and pid not in self.clients:
            del self.players[pid]
            log.warning("client of handed-off player %s never arrived (token %d): removed player", pid, token)
            self.moves()

    async def leader_loop(self):
        while True:
            try:
                async with ws.connect(f"ws://{LEADER}") as w:
                    held = [s for s, owner in enumerate(self.owners) if owner == self.id and self.is_valid_lease()]
                    await w.send(json.dumps({"type": "register", "id": self.id, "addr": self.addr,
                                                  "epoch": self.epoch, "shards": held}))
                    log.info("registered with leader at %s (epoch %d, holding shards %s)", LEADER, self.epoch, held)
                    self.leader = w
                    self.send_heartbeat()
                    async for c in w:
                        msg = json.loads(c)
                        if msg["type"] == "shard_map":
                            self.apply_map(msg)
                        else:
                            self.expires = max(self.expires, msg["sent"] + FOLL_LEASE)
                            log.debug("heartbeat acknowledged: lease valid for %.1fs", self.expires - time.monotonic())
                log.warning("connection to leader closed; reconnecting")
            except (OSError, ws.ConnectionClosed) as e:
                log.warning("leader at %s unreachable (%s); retrying", LEADER, describe(e))
            self.leader = None
            await asyncio.sleep(1.0)

    def send_heartbeat(self):
        counts = [sum(shard_of(p["x"]) == s for p in self.players.values()) for s in range(SHARDS)]
        log.debug("sending heartbeat: %d players, per-shard counts %s", len(self.players), counts)
        ws.broadcast([self.leader], json.dumps({"type": "heartbeat", "sent": time.monotonic(),
                                             "player_count": len(self.players), "shard_counts": counts}))

    # Allow the leader to assign an empty shard ot another serverr
    def release(self, s):
        if (not self.is_valid_lease() or self.owners[s] != self.id
                or any(shard_of(p["x"]) == s for p in self.players.values())):
            log.info("refused to release shard %d (no valid lease, not mine, or players still in it)", s)
            return False
        self.owners[s] = None
        log.info("released shard %d at the leader's request", s)
        return True

    def apply_map(self, msg):
        if msg["epoch"] <= self.epoch:
            log.debug("ignored stale shard map (epoch %d, mine is %d)", msg["epoch"], self.epoch)
            return  # stale
        self.epoch, self.owners = msg["epoch"], msg["owners"]
        log.info("applied shard map, epoch %d: owners %s (mine: %s)", self.epoch, self.owners,
                 [s for s, owner in enumerate(self.owners) if owner == self.id])

        for pid, dot in list(self.players.items()):
            if self.find_owner(dot["x"]) != self.id:
                log.warning("dropping player %s at (%d, %d): shard %d is no longer mine",
                            pid, dot["x"], dot["y"], shard_of(dot["x"]))
                self.drop_player(pid)
        followers = msg["followers"]
        for peer_id, peer in list(self.others.items()):
            if followers.get(peer_id) != peer.addr:
                log.info("peer %s at %s is gone from the shard map: disconnecting", peer_id, peer.addr)
                peer.task.cancel()
                del self.others[peer_id]
        for peer_id, addr in followers.items():
            if peer_id != self.id and peer_id not in self.others:
                log.info("new peer %s at %s: connecting", peer_id, addr)
                self.others[peer_id] = Foll_con(self, addr)
        self.remote = {peer_id: dots for peer_id, dots in self.remote.items() if peer_id in followers}
        self.moves()

    async def tick(self):
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            if self.leader:
                self.send_heartbeat()
            valid = self.is_valid_lease()
            if valid != self.lease_was_valid:
                self.lease_was_valid = valid
                if valid:
                    log.info("lease acquired: serving players in my shards")
                else:
                    log.warning("lease expired: no longer accepting players or moves")
            if self.players and not self.is_valid_lease():
                log.warning("dropping all %d players: no valid lease", len(self.players))
                for pid in list(self.players):
                    self.drop_player(pid)
                self.moves()

    async def run(self):
        host, port = self.addr.split(":")
        async with ws.serve(self.handle_incoming, host, int(port)):
            log.info("listening on ws://%s", self.addr)
            await asyncio.gather(self.leader_loop(), self.tick())

if __name__ == "__main__":
    setup_logging(f"follower {sys.argv[1]}")
    asyncio.run(Follower(sys.argv[1], sys.argv[2]).run())