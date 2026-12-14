# Sharded MMO Game Server

Distributed Systems, Project 2026 · University of Helsinki · **Group 12**
Radiya Mostaine · Mohamed Adil Sadqui · Onni Laukkala

A multiplayer game whose map is split into **zones** (called *shards* in the code). Every zone is run
by exactly one server node, players are handed from node to node as they walk across zone borders,
and one node, elected with the **Bully algorithm**, acts as the **leader** that assigns zones and
detects crashed nodes. The game itself is deliberately simple: every player is a dot on a 16 × 16
grid. All the work is in the distributed back end.

The full design, the reasoning behind it and the performance measurements are in the final report.

## Contents

- [Features](#features)
- [Repository layout](#repository-layout)
- [Requirements](#requirements)
- [Running on one machine](#running-on-one-machine)
- [Running on separate machines](#running-on-separate-machines)
- [Things to try](#things-to-try)
- [Measuring performance](#measuring-performance)
- [Where each distributed feature is in the code](#where-each-distributed-feature-is-in-the-code)
- [Configuration](#configuration)
- [Known limitations](#known-limitations)
- [AI usage](#ai-usage)

## Features

- **Zones with one owner each.** The map is split into 16 zones, a 4 × 4 grid of 4 × 4 cells each. Only a zone's
  owner may change the players inside it.
- **Handoff.** A player walking into another node's zone is transferred to that node, and the browser
  is redirected there automatically.
- **Shared view.** Every node shares its players' positions with all other nodes, so every client sees
  every player.
- **Leader election.** All nodes run the same program; the live node with the highest ID becomes
  leader. If the leader crashes, the others elect a new one within about a second.
- **Failure detection and recovery.** Nodes send the leader a heartbeat every second. A node that is
  silent for 5 s is declared dead and its zones are given to the others.
- **Rebalancing.** When a node joins, the leader moves empty zones to it, one every 0.5 s.
- **Scaling.** Nodes can be started while the game is running; the tested setup grows from 3 to 6 nodes
  without restarting anything.

## Repository layout

```
src/
├── follower.py      the node program: players, moves, handoffs, heartbeats, lease, Bully election
├── leader.py        the leader role: shard map, failure detection, zone assignment, rebalancing, joins
├── sharedutils.py   map size, zone count, timers, the NODES table, the RPC helper make_request
├── logutils.py      logging: one line per event, tagged with the node ID
├── index.html       browser client
└── bench.py         latency and throughput measurement from the client side
```

## Requirements

- Python 3.9 or newer (the course VMs have 3.10)
- The `websockets` library, version 14 or newer:

  ```bash
  python3 -m pip install --user websockets
  ```

- A web browser for the client

No other dependencies, and no root access is needed.

## Running on one machine

1. Open three terminals in `src/` and start one node in each:

   ```bash
   python3 follower.py a
   python3 follower.py b
   python3 follower.py c
   ```

   On Windows, use `python` instead of `python3`.

2. After about 5 seconds, node `c` (the highest running ID) is leader and its log shows a line like
   `published shard map, epoch 4: owners ['a', 'b', 'c', 'a', 'b', 'c', ...]` (one owner per zone, 16 in all).

3. Open `src/index.html` in a browser and move your dot with the **arrow keys**. Open a second tab
   for a second player.

4. To scale up, start `d`, `e` and `f` in more terminals while the others keep running. The new
   highest node takes over as leader, and the leader moves empty zones to the new nodes.

The default addresses are `127.0.0.1:8080` to `:8085` for nodes `a` to `f`. If a port is blocked
(Windows sometimes reserves 8080), change the ports in `NODES` (see [Configuration](#configuration)).

Stop a node with **Ctrl+C**.

## Running on separate machines

The course requires every node to run on its own machine. The steps are the same as above, with real
addresses:

1. In `src/sharedutils.py`, set `NODES` to each node's host and port, for example:

   ```python
   NODES = {
       "a": "svm-11.cs.helsinki.fi:51201",
       "b": "svm-11-2.cs.helsinki.fi:51202",
       "c": "svm-11-3.cs.helsinki.fi:51203",
       "d": "svm-11.cs.helsinki.fi:51204",
       "e": "svm-11-2.cs.helsinki.fi:51205",
       "f": "svm-11-3.cs.helsinki.fi:51206",
   }
   ```

   Every machine needs the same `NODES` table, listing every node that may ever run: the Bully
   election only contacts nodes in this table. Nodes in the table that are not running are treated
   as crashed. `d`, `e` and `f` are extra processes on the same three VMs, used to show scaling.

2. Copy `src/` to every machine and start each node on the machine its address names:
   `python3 follower.py a` on svm-11, and so on.

3. Open the client with the node list in the address:

   ```
   index.html?nodes=svm-11.cs.helsinki.fi:51201,svm-11-2.cs.helsinki.fi:51202,svm-11-3.cs.helsinki.fi:51203,svm-11.cs.helsinki.fi:51204,svm-11-2.cs.helsinki.fi:51205,svm-11-3.cs.helsinki.fi:51206
   ```

**On the University of Helsinki VMs**, the machines are only reachable through the `melkki` jump
host (with the university VPN on), so the browser on your laptop needs an SSH tunnel:

```bash
ssh -J <username>@melkki.cs.helsinki.fi \
    -L 51201:svm-11.cs.helsinki.fi:51201 \
    -L 51202:svm-11-2.cs.helsinki.fi:51202 \
    -L 51203:svm-11-3.cs.helsinki.fi:51203 \
    -L 51204:svm-11.cs.helsinki.fi:51204 \
    -L 51205:svm-11-2.cs.helsinki.fi:51205 \
    -L 51206:svm-11-3.cs.helsinki.fi:51206 \
    <username>@svm-11.cs.helsinki.fi
```

Keep that session open and add `&tunnel=1` to the client address, so the page connects to each port
on `127.0.0.1` and the tunnel carries it to the right VM.

A node left running after an SSH session drops keeps its port busy. Stop it before restarting:
`pkill -f "follower.py a"`.

## Things to try

| Try this | What you should see |
| --- | --- |
| Walk a dot across a zone border | Old node logs `starting handoff`, new node logs `accepted handoff` and `arrived via handoff`; the dot keeps moving |
| Close a browser tab | Its node logs `removed player`; the dot disappears from the other tabs |
| Ctrl+C on a node that is not the leader | After 5 s the leader logs `declared dead` and reassigns its zones; its players rejoin elsewhere |
| Start `d`, `e`, `f` while `a`, `b`, `c` run | `f` becomes leader; the new nodes log `applied shard map` with zones of their own |
| Ctrl+C on the leader (the highest running ID) | The others log `lost the leader` and elect the next highest; the other nodes keep their zones and players, and the new leader gives out the old leader's zones after about 4 s |
| Restart the old leader | It wins the election again and takes the leader role back |

Set `LOG_LEVEL=DEBUG` before starting a node to also see heartbeats and every move
(`export LOG_LEVEL=DEBUG` on Linux and macOS, `set LOG_LEVEL=DEBUG` in Windows cmd).

## Measuring performance

With the nodes running:

```bash
python3 bench.py 127.0.0.1:8080 10
```

The first argument is any node (a node that is not the leader redirects to it); the second is the number
of simulated clients. It prints join latency, move latency, handoff latency and throughput. The report's
performance section was measured this way.

Results with 10 clients, all nodes on one Windows laptop (medians; 6-node figures are the mean of two runs):

| Nodes | Move latency | Handoff latency | Throughput |
| --- | --- | --- | --- |
| 3 | 5.4 ms | 33.8 ms | 757 moves/s |
| 6 | 6.8 ms | 35.4 ms | 739 moves/s |

Median latency barely changes with more nodes because a move only involves the node that owns the zone;
the leader role is never involved. Throughput does
not rise because all processes share one CPU here.

## Where each distributed feature is in the code

| Feature | Where |
| --- | --- |
| Shared state: shard map | `Leader.owners` / `Leader.epoch` in `leader.py`; `publish_map` (leader.py) sends it, `apply_map` (follower.py) applies it |
| Shared state: player positions | `Follower.players` and `Follower.remote`; `moves` and `state_msg` broadcast them (`follower.py`) |
| Consistency: map versions (epoch) | `apply_map` ignores any map whose epoch is not newer (`follower.py`) |
| Consistency: one owner per zone (lease) | `FOLL_LEASE` = 4 s < `LEAD_LEASE` = 5 s (`sharedutils.py`); lease extended in `follow`, enforced in `tick` (`follower.py`) |
| Handoff (RPC) | `move`, `transfer`, `receive_transfer` (`follower.py`) |
| Rebalancing (RPC) | `rebalance` (`leader.py`), `release` (`follower.py`) |
| Consensus: Bully election | `start_election`, `elect_leader`, `become_leader`, `on_coordinator` (`follower.py`) |
| Failure detection | `monitor` (`leader.py`) for nodes; `leader_loop` and `follow` (`follower.py`) for the leader |
| Node IDs | the `NODES` table (`sharedutils.py`); IDs are compared alphabetically |

The report gives the exact line numbers.

## Configuration

All settings are in `src/sharedutils.py`:

| Setting | Default | Meaning |
| --- | --- | --- |
| `NODES` | `a` to `f` on `127.0.0.1:8080`–`8085` | Every node's ID and address; also update the default ports in `index.html` if you change them |
| `WIDTH`, `HEIGHT` | 16, 16 | Map size in cells |
| `ZONE_COLS`, `ZONE_ROWS` | 4, 4 | Zones across and down the map |
| `SHARDS` | 16 | Number of zones (`ZONE_COLS × ZONE_ROWS`) |
| `HEARTBEAT_INTERVAL` | 1.0 s | How often a node sends the leader a heartbeat |
| `FOLL_LEASE` | 4.0 s | How long an acknowledged heartbeat lets a node serve its zones |
| `LEAD_LEASE` | 5.0 s | Silence after which the leader declares a node dead; must stay above `FOLL_LEASE` |
| `TRANSFER_TIMEOUT` | 2.0 s | Limit for a handoff, and for the client to arrive after it |
| `ELECTION_TIMEOUT` | 1.0 s | How long a node waits for answers from higher nodes |
| `COORDINATOR_TIMEOUT` | 2.0 s | Leader silence that triggers a new election |

To add a node, add a line to `NODES` (and to the node list given to the client), then start it with its ID.
With 16 zones, up to 16 nodes can own a zone.

## Known limitations

- **No backup copies.** A crashed node's players lose their position and rejoin at a new spot.
- **No majority rule.** During a network split, each isolated part elects its own leader; with three
  nodes fully cut off from each other, there are three leaders.
- **16 zones.** Up to 16 nodes can share the map; a larger world needs more zones.
- **Fixed node list.** Every node that may run must be listed in `NODES` on every machine beforehand,
  because the Bully election needs to know all node IDs and addresses.
- **Every move is broadcast to every node,** so traffic grows with nodes × players.

The report's appendix lists every difference from the design plan and the reason for it.

## AI usage

Parts of this project were made with the help of Claude (Anthropic). The final report's AI usage section
describes all AI use in the project, including the prompts.