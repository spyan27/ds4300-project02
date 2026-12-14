# Step 6: Validation — report notes

Sources: [../../docker-compose.yaml](../../docker-compose.yaml), [../../README.md](../../README.md).
In progress. Only the "whole pipeline in `docker compose up`" item is done so far (2026-12-14 UTC).
It covers Steps 2–5; Step 7 will be added to the same chain.

## What was built

- One compose file. The `compose-sources.yaml` overlay was merged into `docker-compose.yaml`, so graders
  run plain `docker compose up` with no `-f` flags.
- The lake bootstrap moved out of the `spark-iceberg` command into its own one-shot `bootstrap` service.
- Pipeline services chained with `depends_on: condition: service_completed_successfully`:
  ```
  floci (healthy) ─► bootstrap ─► loadgen ─► extract ─► transform ─► integrate
                         └──────► spark-iceberg (JupyterLab)
  ```
- `integrate` (Step 5) added after `transform` on 2026-12-14.
- Floci's healthcheck timing overridden (`start_period: 180s`, image's own test kept): after an unclean stop Floci
  took 73 s to listen, longer than the image's window of about 35 s, and `up` failed with `container ... is unhealthy`.
- `extract` and `transform` no longer sit behind `profiles:`, so `up` runs them. `smoke-test` keeps its
  `test` profile.
- Shared AWS settings moved into one YAML anchor (`x-aws-env`) instead of being repeated per service.
- Run everything:
  ```bash
  docker compose up --build
  # or in the background:
  docker compose up -d --build && docker compose wait integrate
  ```
- Run one step on its own: `docker compose run --rm --no-deps <service>`.

## Decisions and why

- **Chain one-shot services, not one big script.** Each step stays its own container with its own image
  and log. A failed step exits non-zero, Compose doesn't start the steps after it, and `up` prints
  `service "<name>" didn't complete successfully`. The checks inside each job become the gate between layers.
- **Separate `bootstrap` service.** `spark-iceberg` runs Jupyter and never exits, so nothing could wait for
  "bootstrap finished" while it was part of that container's command. As a one-shot, both `loadgen` and
  `spark-iceberg` can wait for it.
- **Linear order.** `loadgen` doesn't need the lake buckets, but running it after `bootstrap` keeps a single
  readable chain. The bootstrap takes about 8 s, so the cost is small.
- **Merged file instead of `include:` or `COMPOSE_FILE`.** The overlay also changed `spark-iceberg`'s
  volumes, and `include:` refuses to redefine a service. `COMPOSE_FILE` would need a committed `.env`.
- **Reruns are safe by design.** Each `up` runs the whole chain again: `loadgen` leaves existing sources
  alone (no re-seeding, which matches "don't spam data sources"), `extract` replaces the same day's folder,
  and `transform` creates or replaces each table.

## Numbers

Warm run of `docker compose up -d --build` (images cached, sources already loaded), 2026-12-14:

| Step | Service | Duration | Exit |
|---|---|---|---|
| platform | `bootstrap` | 7.7 s | 0 |
| 2 | `loadgen` | 3.5 s | 0 |
| 3 | `extract` | 4.5 s | 0 |
| 4 | `transform` | 56.3 s | 0 |

`up -d` returned after about 25 s, once `transform` had started. `transform` ended with
`done: 8 silver table(s) written, 72 check(s) passed, 0 failed`. A cold first run also builds the images
(about 5–10 min) and creates the RDS and DocumentDB sidecars.

## Evidence

- `docker compose ps -a` after the run: `bootstrap`, `loadgen`, `extract`, `transform` all `Exited (0)`;
  `floci` healthy; `spark-iceberg` up, with Jupyter answering HTTP 200 on port 8888.
- `docker compose wait transform` → `exited with status code 0`.
- Step logs end with `[bootstrap] done`, `[loadgen] done: all source counts match the files`,
  `[extract] done: 3 dataset(s) landed ...`, `[clean] done: 8 silver table(s) written ...`.

## Spec checklist

- [ ] Compare row counts raw → clean → curated; document differences. (Step 5 tables exist; silver → gold already
  reconciled in step-5-integration.md: 4,368 → 4,368 listings, 22 census neighborhoods)
- [ ] Join keys in curated tables not null, and unique where expected. (checked inside the integrate job and in
  step5_checks §4; still needs its own Step 6 write-up)
- [ ] By-hand trace of three records from source system to curated table. (needs Step 5)
- [x] Run the entire pipeline, including setting up and bootstrapping the source systems, as part of
  `docker compose up`. Done for Steps 2–5; Step 7 (Athena views) gets added to the chain.

## Slide ideas

- Pipeline DAG diagram: the chain above, one box per service, labelled with its step and medallion layer.
- "One command" slide: `docker compose up --build` → table of steps with durations and exit codes.
- "Fails closed" slide: a failed check stops the chain; nothing downstream runs on bad data.

## Issues and open questions

- The forced-failure path (a step exiting non-zero stops the chain) relies on standard Compose behavior and
  hasn't been demonstrated on this repo yet. A quick demo for the deck: break a baseline count, run `up`,
  and screenshot the `didn't complete successfully` message.
- After a Docker Desktop restart, Floci restarts the RDS sidecar but not the DocumentDB one, so `loadgen`
  fails with `No route to host` and the chain stops at Step 2 (README troubleshooting has the fix). A fresh
  clone on a fresh Docker isn't affected. This is worth hardening before grading.
- `docker compose start` after `stop` also reruns the one-shot steps (about 1 min, safe).
- `integrate` (Step 5) is in the chain. Step 7's Athena views go in a `serve` service after it, and the Step 6 checks
  could run as a final `validate` service.
- Full `docker compose up -d --build` with warm images, through `integrate`: 144 s, every step exit 0 (2026-12-14).
