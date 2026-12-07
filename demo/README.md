## LLM Usage

index.html and logutils.py are entirely AI-generated. These files don't involve systems design decisions, the former is a browser client built to match the distributed backend, while the latter is a module that prints diagnostics to stdout.

Claude Opus 5.5 was utilized as a consultant, proofreader, and formatting and debugging assistant when writing the rest of the files in this directory. Miscellaneous snippets (eg. all log messages and the make_request rpc helper) are generated. System-wide, the model had permission for minor adjustments such as changing timeouts, but not for large-scale architectural decisions.

## Implementation details

-Two RPCs, follower.release by leader to release a shard held by a follower, and follower.receive_transfer by a follower on another follower when a player is transferred between shards owned by different followers. Everything else is messages via websockets.

-Messages that are expected to be rare (handoffs, releases, new players joining) use 1 connection per request, the rest (heartbeats, dots moving) keep the connection open.

-Replication & leader elections not implemented.

-Vector clocks not implemented, the leader increments self.epoch each time it broadcasts a changed shard ownership configuration. Followers discard configurations with an outdated epoch to prevent ownership conflicts.

-Epoch survives a leader crash: a restarted leader starts at 0, the followers send their epochs when they register with the new leader and the leader adopts the highest one.

-Followers send heartbeats and leader replies.

-Leader IP hardocded in sharedutils.py, followers use that to register.

-FOLL_LEASE is extended with heartbeats, if it expires the follower drops its shards. The lease period is required for situations where the leader can't remove shards from a follower that has become unreachable. If the follower were to later reconnect and still be allowed to hold ownership of its shards, the same shards would have multiple owners after being reassigned by the leader.

## How to play

Open 3 terminals, run (in different terminals)

```
python3 leader.py

python3 follower.py a 127.0.0.1:8081

python3 follower.py b 127.0.0.1:8082
```

Open index.html in browser to play.