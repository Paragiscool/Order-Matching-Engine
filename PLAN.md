# Build Plan

Target: 7 weeks of building + 1 buffer week, solo, alongside placement prep.

## Scope guardrails (read this first)

It's easy to scope-creep a matching engine into "build a real exchange."
Don't. For this project:
- 3 symbols is enough (`BTC-USD`, `ETH-USD`, `AAPL` are wired up by default).
- Only LIMIT and MARKET orders. No stop orders, no iceberg orders, no
  time-in-force variants beyond "GTC" (limit) and "IOC" (market).
- No level-3 (per-order) depth-of-book streaming to clients — the demo page
  shows the trade tape and your own order status, not full book depth. Full
  depth snapshots are a good week-8+ stretch goal, not core scope.
- No native Postgres table partitioning out of the box (see the comment in
  `infra/init-db/001_schema.sql`) — know the design, don't necessarily build
  the ops tooling for it.

If you find yourself building any of the above before finishing the core
loop end-to-end, stop and come back to it only if you have time left.

## Week 1 — Foundations
- [x] Directory structure, shared event schemas, Docker Compose skeleton (this repo already has all of this — start from here)
- [ ] Read through `ARCHITECTURE.md` end to end before writing more code — it explains *why* things are wired this way, which is what you'll actually be asked about in interviews
- [ ] `docker compose up` and get Redpanda / Redis / Postgres healthy (this is the first real debugging session — expect to tweak Redpanda flags for your pulled image version)

## Week 2 — Ingestion path
- [ ] Confirm `POST /orders` publishes to `orders.incoming` with the right partition key (`symbol`) — verify with `rpk topic consume orders.incoming` against the running Redpanda container
- [ ] Load-test the rate limiter in isolation: fire concurrent requests from two terminals and confirm the 429s kick in at the configured burst size, not later

## Week 3 — Matching engine core
- [ ] Re-run `python -m unittest discover -s services/matching_engine/tests` — these already pass; extend them if you add order types
- [ ] Wire the consume loop to a **local, non-Docker** Redpanda/Kafka first if that's faster to iterate on than full compose rebuilds
- [ ] Manually trace through one crossing trade end-to-end in the logs: new order in, fill computed, trade + update published

## Week 4 — Notification + demo page
- [ ] Open `services/notification/app/static/index.html` (served at `/demo` once notification is running) and confirm the trade tape updates live
- [ ] Submit a few orders from the demo page itself and confirm "my orders" updates

## Week 5 — Persistence
- [ ] Confirm trades land in Postgres: `SELECT * FROM trades ORDER BY executed_at DESC LIMIT 10;`
- [ ] Kill the persistence container mid-run, restart it, and confirm no duplicate trade rows appear (this is the idempotency guarantee — actually go verify it, don't just trust the code comment)

## Week 6 — Observability + tests
- [ ] `docker compose up prometheus` and confirm all 4 targets show as UP at `http://localhost:9090/targets`
- [ ] Add Grafana manually (not pre-configured here) — add Prometheus as a data source, build 2–3 panels: orders/sec, match latency, active WS connections
- [ ] Stretch goal if time allows: integration test with Testcontainers spinning up real Redpanda + Postgres in CI

## Week 7 — Load test + polish
- [ ] Run `scripts/load_test.py` with Locust, let it run steady for 1–2 minutes, record real p50/p95/p99 latency and sustained req/sec
- [ ] Fill in the bracketed `[X]`, `[Y]`, `[Z]` placeholders in your CV bullets with those real numbers — not before
- [ ] Set up the GitHub Actions workflow (`.github/workflows/ci.yml` is already here) on your actual repo and get it green

## Week 8 — Buffer
- Absorb whatever slipped. If you're ahead: try the exactly-once-ish
  idempotency fix described in `ARCHITECTURE.md`, or record a short demo
  clip/GIF for your README.

## What "done enough for the CV" looks like
- `docker compose up` brings up a working system on a fresh machine
- You've personally run the load test and have real numbers, not estimates
- You can explain, without looking anything up, why orders are partitioned
  by symbol and what would break if they weren't
- You've killed at least one service mid-run on purpose and watched the
  system recover (or not — and you know why)
