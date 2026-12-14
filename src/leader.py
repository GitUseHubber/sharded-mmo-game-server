import asyncio
import json
#import jsonrpc_websocket
import time
import websockets as ws
from sharedutils import *
from logutils import get_logger, setup_logging

log = get_logger("leader")

class Foll_info:
    def __init__(self, follower_id, addr, w):
        self.id = follower_id
        self.addr = addr                   
        self.ws = w                       
        self.last_heartbeat = time.monotonic()
        self.player_count = 0              
        self.shard_counts = []

class Leader:
    def __init__(self, epoch):
        self.owners = SHARDS*[None]
        self.epoch = epoch
        self.followers = {}           
        self.rebalancer = None        
        self.grace_until = time.monotonic() + FOLL_LEASE
        self.coordinate = None

    def begin(self):
        self.coordinate = asyncio.create_task(self.monitor())

    def end(self):
        self.coordinate.cancel()
        if self.rebalancer:
            self.rebalancer.cancel()

        cons = [f.ws for f in self.connected()]
        self.followers.clear()
        for c in cons:
            asyncio.create_task(c.close())

    def shards_of(self, follower_id):
        return [s for s, owner in enumerate(self.owners) if owner == follower_id]

    def connected(self):
        return [f for f in self.followers.values() if f.ws]

    def publish_map(self):
        self.epoch += 1
        shard_map = {"type": "shard_map", "epoch": self.epoch, "owners": self.owners,
                     "followers": {f.id: f.addr for f in self.followers.values()}}
        ws.broadcast([f.ws for f in self.connected()], json.dumps(shard_map))
        log.info("published shard map, epoch %d: owners %s", self.epoch, self.owners)

    def assign_unowned(self):
        live = [f.id for f in self.connected()]
        if time.monotonic() < self.grace_until or not live or None not in self.owners:
            return False
        for s, owner in enumerate(self.owners):
            if owner is None:
                self.owners[s] = min(live, key=self.owners.count)
                log.info("assigned unowned shard %d to follower %s", s, self.owners[s])
        return True


    # Moving empty shards to minimize load per server. Shards with players not touched to maximize availability (CAP).
    async def rebalance(self):
        live = sorted(self.connected(), key=lambda f: len(self.shards_of(f.id)))
        if len(live) < 2:
            return
        src, dst = live[-1], live[0]
        if len(self.shards_of(src.id)) - len(self.shards_of(dst.id)) <= 1:
            return
        empty = [s for s, count in enumerate(src.shard_counts) if count == 0 and self.owners[s] == src.id]
        if not empty:
            return
        s = empty[0]

        log.info("rebalancing: asking follower %s (%d shards) to release empty shard %d for follower %s (%d shards)",
                 src.id, len(self.shards_of(src.id)), s, dst.id, len(self.shards_of(dst.id)))
        reply = await make_request(src.addr, {"type": "release", "shard": s}, DOT_TIMEOUT)
        frozen = reply["ok"] if reply else None
        if frozen is False:
            log.info("follower %s refused to release shard %d", src.id, s)
            return
        if frozen and self.owners[s] == src.id and dst.ws and self.followers.get(dst.id) is dst:
            self.owners[s] = dst.id
            log.info("moved shard %d from follower %s to follower %s", s, src.id, dst.id)
        else:
            log.warning("did not move shard %d to follower %s: %s", s, dst.id,
                        "no reply from follower " + src.id if frozen is None
                        else "the shard map changed while it was being released")
        self.publish_map()

    # register = new follower joins the system or an unreachable follower returns.
    #  join=new browser client joining. Spawn location assigned to follower with the smallest players/shards ratio, client sent to said follower.
    async def handle_connection(self, w, msg):
        try:
            if msg["type"] == "register":
                await self.serve_follower(w, msg)
                return
            ready = [f for f in self.connected() if self.shards_of(f.id)]
            if ready:
                f = min(ready, key=lambda f: f.player_count / len(self.shards_of(f.id)))
                f.player_count += 1
                await w.send(json.dumps({"type": "join_ok", "url": f"ws://{f.addr}"}))
                log.info("player join request: sent to follower %s at %s", f.id, f.addr)
            else:
                log.info("player join request refused: no follower holds a shard yet")
        except ws.ConnectionClosed:
            pass

    async def serve_follower(self, w, msg):
        follower_id = msg["id"]
        known = follower_id in self.followers
        rec = self.followers[follower_id] = Foll_info(follower_id, msg["addr"], w)
        log.info("follower %s %s at %s (epoch %d, holds shards %s)", follower_id,
                 "re-registered" if known else "registered", msg["addr"], msg["epoch"], msg["shards"])
        if msg["epoch"] > self.epoch:
            log.info("adopting epoch %d from follower %s", msg["epoch"], follower_id)
        self.epoch = max(self.epoch, msg["epoch"])
        for s in msg["shards"]:
            if self.owners[s] in (None, follower_id):
                self.owners[s] = follower_id
            else:
                log.warning("follower %s claims shard %d, but it belongs to follower %s: claim ignored",
                            follower_id, s, self.owners[s])
        self.assign_unowned()
        self.publish_map()

        try:
            async for c in w:
                if self.followers.get(follower_id) is not rec:
                    break
                heartbeat = json.loads(c)
                rec.last_heartbeat = time.monotonic()
                rec.player_count, rec.shard_counts = heartbeat["player_count"], heartbeat["shard_counts"]
                log.debug("heartbeat from follower %s: %d players, per-shard counts %s",
                          follower_id, rec.player_count, rec.shard_counts)
                await w.send(json.dumps({"type": "heartbeat_ack", "sent": heartbeat["sent"]}))
        finally:
            rec.ws = None
            if self.followers.get(follower_id) is rec:
                log.warning("lost connection to follower %s (declared dead after %.0fs without heartbeats)",
                            follower_id, LEAD_LEASE)
            else:
                log.info("closed stale connection of follower %s", follower_id)

    async def monitor(self):
        while True:
            await asyncio.sleep(0.5)
            dead = [f for f in self.followers.values() if time.monotonic() - f.last_heartbeat > LEAD_LEASE]
            for f in dead:
                del self.followers[f.id]
                orphaned = self.shards_of(f.id)
                self.owners = [None if owner == f.id else owner for owner in self.owners]
                log.warning("follower %s sent no heartbeat for %.0fs: declared dead, its shards %s are now unowned",
                            f.id, LEAD_LEASE, orphaned)
            if self.assign_unowned() or dead:
                self.publish_map()
            if time.monotonic() >= self.grace_until and (self.rebalancer is None or self.rebalancer.done()):
                self.rebalancer = asyncio.create_task(self.rebalance())