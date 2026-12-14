import asyncio
import json
import random
import sys
import time
import websockets as ws
from sharedutils import *
from logutils import describe, get_logger, setup_logging
from leader import Leader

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
    def __init__(self, id):
        self.id = id
        self.addr = NODES[self.id]
        self.leader = None
        self.leader_addr = None
        self.lead = None
        self.election = None
        self.coordinator_seen = None

        self.epoch = 0
        self.owners = SHARDS * [None]
        self.expires = 0.0
        self.lease_was_valid = False  # only used to log lease changes

        self.players = {}
        self.clients = {}
        self.inflight = set()
        self.arrivals = {}
        self.last_plr = 0
        # random tag for this run, so a restarted node never reuses the player IDs of its last run
        self.run_tag = f"{random.getrandbits(16):04x}"
        self.last_token = 0

        self.others = {}
        self.remote = {}

    def is_valid_lease(self):
        return time.monotonic() < self.expires

    # fetch owner of the zone that holds cell (x, y); None outside the map
    def find_owner(self, x, y):
        return self.owners[shard_of(x, y)] if 0 <= x < WIDTH and 0 <= y < HEIGHT else None

    def is_space_empty(self, x, y):
        return (self.is_valid_lease() and self.find_owner(x, y) == self.id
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
                elif msg["type"] == "register" or msg["type"] == "join":
                    if self.election and not self.lead:
                        await asyncio.wait([self.election])
                    if self.lead:
                        await self.lead.handle_connection(w, msg)
                    else:
                        await w.send(json.dumps({"type": "not_leader", "leader": self.leader_addr}))
                    return
                elif msg["type"] == "election":
                    log.info("election message from node %s", msg["id"])
                    self.start_election()
                    await w.send(json.dumps({"ok": True}))
                elif msg["type"] == "coordinator":
                    await w.send(json.dumps(self.on_coordinator(msg["id"], msg["addr"])))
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
            pid = f"{self.id}-{self.run_tag}-{self.last_plr}"
            x, y = random.choice(cells)
            self.players[pid] = {"x": x, "y": y}
            log.info("new player %s placed at (%d, %d)", pid, x, y)
        self.clients[pid]=w
        try:
            await w.send(json.dumps({"type": "welcome", "id": pid, "width": WIDTH, "height": HEIGHT,
                                     "zone_cols": ZONE_COLS, "zone_rows": ZONE_ROWS}))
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
        owner = self.find_owner(x, y)
        if self.is_space_empty(x, y):
            dot["x"], dot["y"] = x, y
            log.debug("player %s moved %s to (%d, %d)", pid, direction, x, y)
            self.moves()
        elif owner in self.others:
            log.info("player %s is moving to (%d, %d) in shard %d of follower %s: starting handoff",
                     pid, x, y, shard_of(x, y), owner)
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

    def start_election(self):
        if self.election is None or self.election.done():
            self.election = asyncio.create_task(self.elect_leader())

    async def elect_leader(self):
        while True:
            self.coordinator_seen.clear()
            higher = sorted(n for n in NODES if n > self.id)
            log.info("starting an election: asking nodes %s", higher)
            replies = await asyncio.gather(*(make_request(NODES[n], {"type": "election", "id": self.id},
                                                          ELECTION_TIMEOUT) for n in higher))
            if not any(replies):
                await self.become_leader()
                return
            log.info("a node with a higher id answered: waiting for the new leader to announce itself")
            try:
                await asyncio.wait_for(self.coordinator_seen.wait(), COORDINATOR_TIMEOUT)
                return
            except asyncio.TimeoutError:
                log.warning("no leader announced itself within %.0fs: starting the election again", COORDINATOR_TIMEOUT)

    async def become_leader(self):
        others = sorted(n for n in NODES if n != self.id)
        log.info("no node with a higher id answered: announcing myself as leader to nodes %s", others)
        replies = await asyncio.gather(*(make_request(NODES[n], {"type": "coordinator", "id": self.id, "addr": self.addr},
                                                      ELECTION_TIMEOUT) for n in others))
        if self.coordinator_seen.is_set() or any(r and not r["accepted"] for r in replies):
            log.info("a node with a higher id is taking over: not becoming leader")
            return
        if not self.lead:
            epoch = max([self.epoch] + [r["epoch"] for r in replies if r])
            self.lead = Leader(epoch)
            self.lead.begin()
            log.info("I am the leader now (epoch %d); waiting %.0fs for followers to reclaim their shards "
                     "before assigning the rest", epoch, FOLL_LEASE)
        self.set_leader(self.addr)

    def on_coordinator(self, leader_id, addr):
        epoch = max(self.epoch, self.lead.epoch if self.lead else 0)
        if leader_id < self.id:
            log.info("node %s announced itself as leader, but my id is higher: starting an election", leader_id)
            self.start_election()
            return {"epoch": epoch, "accepted": False}
        if self.lead:
            log.info("stepping down: node %s has a higher id", leader_id)
            self.lead.end()
            self.lead = None
        if addr != self.leader_addr:
            log.info("node %s at %s is the new leader", leader_id, addr)
        self.set_leader(addr)
        self.coordinator_seen.set()
        return {"epoch": epoch, "accepted": True}

    def set_leader(self, addr):
        if addr != self.leader_addr:
            self.leader_addr = addr
            if self.leader:
                asyncio.create_task(self.leader.close())

    async def leader_loop(self):
        while True:
            addr = self.leader_addr
            if addr is None:
                self.start_election()
                await asyncio.sleep(0.2)
                continue
            try:
                async with ws.connect(f"ws://{addr}", open_timeout=ELECTION_TIMEOUT, close_timeout=1) as w:
                    if addr == self.leader_addr:
                        await self.follow(w, addr)
            except (OSError, ws.ConnectionClosed, asyncio.TimeoutError) as e:
                if addr == self.leader_addr:
                    log.warning("lost the leader at %s (%s): starting an election", addr,
                                f"no message for {COORDINATOR_TIMEOUT}s" if isinstance(e, asyncio.TimeoutError)
                                else describe(e))
                    self.leader_addr = None
            self.leader = None
            await asyncio.sleep(1.0)

    async def follow(self, w, addr):
        held = [s for s, owner in enumerate(self.owners) if owner == self.id and self.is_valid_lease()]
        await w.send(json.dumps({"type": "register", "id": self.id, "addr": self.addr,
                                      "epoch": self.epoch, "shards": held}))
        log.info("registered with leader at %s (epoch %d, holding shards %s)", addr, self.epoch, held)
        self.leader = w
        self.send_heartbeat()
        while True:
            msg = json.loads(await asyncio.wait_for(w.recv(), COORDINATOR_TIMEOUT))
            if msg["type"] == "shard_map":
                self.apply_map(msg)
            elif msg["type"] == "heartbeat_ack":
                self.expires = max(self.expires, msg["sent"] + FOLL_LEASE)
                log.debug("heartbeat acknowledged: lease valid for %.1fs", self.expires - time.monotonic())
            elif msg["type"] == "not_leader":
                log.info("node at %s is not the leader (it says the leader is %s)", addr, msg["leader"] or "unknown")
                self.leader_addr = None if msg["leader"] in (addr, self.addr) else msg["leader"]
                return

    def send_heartbeat(self):
        counts = [sum(shard_of(p["x"], p["y"]) == s for p in self.players.values()) for s in range(SHARDS)]
        log.debug("sending heartbeat: %d players, per-shard counts %s", len(self.players), counts)
        ws.broadcast([self.leader], json.dumps({"type": "heartbeat", "sent": time.monotonic(),
                                             "player_count": len(self.players), "shard_counts": counts}))

    # Lets the leader move an empty shard to another server
    def release(self, s):
        if (not self.is_valid_lease() or self.owners[s] != self.id
                or any(shard_of(p["x"], p["y"]) == s for p in self.players.values())):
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
            if self.find_owner(dot["x"], dot["y"]) != self.id:
                log.warning("dropping player %s at (%d, %d): shard %d is no longer mine",
                            pid, dot["x"], dot["y"], shard_of(dot["x"], dot["y"]))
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
        self.coordinator_seen = asyncio.Event()
        host, port = self.addr.split(":")
        async with ws.serve(self.handle_incoming, host, int(port)):
            log.info("listening on ws://%s", self.addr)
            await asyncio.gather(self.leader_loop(), self.tick())

if __name__ == "__main__":
    setup_logging(f"follower {sys.argv[1]}")
    asyncio.run(Follower(sys.argv[1]).run())
