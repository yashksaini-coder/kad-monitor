# libp2p DHT Monitor

[![CI](https://github.com/yashksaini-coder/kad-monitor/actions/workflows/ci.yml/badge.svg)](https://github.com/yashksaini-coder/kad-monitor/actions/workflows/ci.yml)
![Status: non-essential](https://img.shields.io/badge/status-non--essential-lightgrey)
![Archived](https://img.shields.io/badge/repo-archived-inactive)

> **Archived learning project — read-only, not maintained.** Built to explore
> py-libp2p and to demonstrate one idea with measurements: dual-layer
> `trio.CapacityLimiter` back-pressure for DHT queries. The code runs and the
> tests pass, but it is a demo of a specific technical claim, not a
> general-purpose DHT monitor or production software.

A test harness and real-time dashboard for a `DHTQueryCoordinator` that stops
background DHT random walks from exhausting streams and starving user queries.

![Dashboard under STRESSED scenario at 12 QPS — query pool saturated, back-pressure engaged](docs/images/dashboard.jpg)

*STRESSED scenario at 12 QPS: the query pool is saturated (10/10), and excess
queries queue instead of exhausting streams.*

## The idea

In the original py-libp2p behaviour, random walks and user queries competed
for unlimited streams, timed-out queries leaked stream slots
(`Stream limit exceeded`), and later calls hung forever. The fix is three
nested limiters:

| Layer | Limiter | Role |
|---|---|---|
| **A** | `DHTQueryCoordinator._query_limiter` | Hard cap on all DHT queries (default 10) |
| **B** | `DHTQueryCoordinator._rw_limiter` | Sub-cap on background random walks (default 3) |
| **C** | `StreamManager._limiter` | Hard cap on physical streams (default 50) |

Background walks must hold a Layer B slot *and* a Layer A slot; user queries
need only Layer A. So walks can never take more than 3 of the 10 query slots.
Every acquisition is an `async with`, stream slots are released in a
`finally`, and `trio.move_on_after` enforces a per-query deadline.

Everything runs in a single Trio event loop: the coordinator, a simulated
Kademlia network (or a real py-libp2p node), background workers, and a FastAPI
app served by Hypercorn that pushes a full snapshot over WebSocket every 500ms.

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python main.py
# Dashboard → http://localhost:8000/
# API docs  → http://localhost:8000/docs
```

Or with Docker: `docker compose up`.

To see the fix under pressure, start with
`python main.py --scenario STRESSED` and run the load generator from the
dashboard at 10+ QPS. Tests: `pytest tests/ -v`.

## Measured result

```bash
python main.py --experiment experiments/baseline.json
```

Runs an identical 30 QPS workload (STRESSED, 60 nodes, 20s per arm) against an
unprotected arm and a protected arm, headless, and writes JSON + HTML reports
to `reports/`. A representative run:

| Metric | unprotected | protected |
|---|---|---|
| Peak concurrent queries | **32** | **10** (the cap) |
| Peak queued (waiting) | 1 | 312 |
| Achieved QPS | 29.1 | 29.0 |

Same throughput, bounded concurrency: excess load waits in line instead of
exhausting streams.

## Real py-libp2p mode

Simulated mode is the default and never imports `libp2p`. Real mode wraps an
actual node behind the same interface, so the coordinator and workers are
unchanged:

```bash
pip install libp2p==0.6.0 multiaddr base58
python main.py --mode real --libp2p-port 4001 --bootstrap /ip4/1.2.3.4/tcp/4001/p2p/PeerID...
```

`libp2p==0.6.0` does not install on Python 3.14, and this mode is
under-verified (see limitations).

## Documentation

| Doc | What's in it |
|---|---|
| [docs/SETUP.md](docs/SETUP.md) | Dev environment, running, testing, real-libp2p mode, code layout |
| [docs/CLI.md](docs/CLI.md) | Every flag with defaults, experiment config, recipes |
| [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) | Docker Compose deployment, exposure/safety, observability |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Ground rules, test expectations, commit/PR conventions |
| `http://localhost:8000/docs` | Live reference for every REST endpoint |

## Known limitations

- **No idle state.** The random-walk worker fires a lookup every 4s from boot,
  so the dashboard opens mid-flight. `--no-enable-random-walk` disables it.
- **The dashboard assumes domain knowledge.** Kademlia terms, limiter
  semantics, and the Layer A/B/C nesting are not explained on screen.
- **Scenarios are fixed presets.** Latency, jitter, offline ratio, and error
  rates are hardcoded in `ScenarioConfig` (`src/dht_simulation.py`), as are
  k-bucket size, max hops, and lookup fan-out.
- **The core is more general than the framing.** `find_peer` accepts any async
  callable and never inspects the result; the limiter engine would gate any
  async workload.
- **Real mode is under-verified.** Hop counts are approximated, the pubsub
  receive path is not surfaced, and `StreamManager` counts synthetic slots
  rather than real libp2p streams.

## Parked roadmap

Recorded for completeness; none of it is planned.

1. **Cold open** — idle first paint, opt-in traffic, and a guided
   "without limits → with limits → compare" walkthrough.
2. **Self-explaining UI** — in-panel explanations of the layers and metrics.
3. **Editable scenarios** — expose `ScenarioConfig` through the API and dashboard.
4. **Concurrency sweep** — sweep `max_queries` across experiment arms to show
   throughput flat while p95 and queue depth climb.
5. **Generic harness** — decouple the limiter engine and experiment runner
   from the DHT.
