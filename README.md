# Cost-Aware Adaptive Trigger Control for Variable Streaming Workloads

Capstone project (Yunus Başkan). An experimental study using Apache Spark Structured Streaming.

**Research question.** Under variable workloads, can an EWMA-based adaptive trigger policy achieve a lower pre-defined latency–CPU cost than the best fixed trigger configuration for each workload, after accounting for the overhead of the query restarts it requires?

A running Spark query cannot change its trigger, so every adaptation is a query restart from the same checkpoint. The study therefore measures the benefit of adaptation and its cost (restart and recovery time, CPU) and checks that no record is lost or duplicated.

```
NYC TLC trips ──► replay (seeded schedule, T1) ──► Kafka (4 partitions) ──► Spark Structured Streaming ──► Delta Lake (T4)
                                                                                 ▲   (foreachBatch, idempotent)
                                                     controller + policy ────────┘   restart with a new trigger
                                                     Prometheus / Grafana
```

- **Latency** = T4 − T1 per record (T1: replay send time, T4: Delta commit of the record's micro-batch).
- **Cost** = 0.5 · p95 / p95_ref + 0.5 · (CPU-s per 1M records) / CPU_ref, reference = best fixed trigger of the workload chosen in the pilot.
- **Strategies**: fixed trigger 2 s, 5 s, 10 s; adaptive policy choosing among the same three. Batch is a resource and correctness reference only.
- **Workloads**: low / medium / high = 0.1 / 0.4 / 0.7 R, bursty 0.1 R ↔ 0.9 R, with measured capacity R = 32,000 records/s. Each run lasts 180 s after a 120 s JVM warm-up.
- **Design**: pilot (seeds 1–5) → frozen parameters → main experiment (4 workloads × 4 strategies × 10 seeds = 160 runs, randomised order) → paired t-test / Wilcoxon with Holm correction.

## Repository layout

| Path | Content |
|---|---|
| `config/experiment.yaml` | All settings; `config/frozen_params.yaml` is written after the pilot and not changed afterwards |
| `src/capstone/` | Library: policy, cost, statistics, correctness checks, replay, Spark job, controller |
| `scripts/` | Experiment steps (see below) and calibration labs (`lab.py`) |
| `tests/test_core.py` | Unit tests for policy, cost, statistics, workloads and correctness logic (no Spark needed) |
| `monitoring/` | Prometheus and Grafana configuration (dashboard as code) |
| `results/runs.jsonl` | One line per run with all metrics; `results/plan_*.csv` are the randomised run plans |
| `results/pilot/` | Pilot summaries and figures; `stage_b_v1_guard_bug/` archives the first stage B execution, which ran with an overload-guard bug (see V-002 in the decision log) |
| `runs/<run_id>/` | Per-run samples (`samples.json`) and calibration results (`runs/lab3`, `runs/lab4`) |
| `docs/04-karar-gunlugu.md` | Dated design decision log with the calibration evidence (Turkish) |
| `docs/revised_proposal/` | Revised proposal |
| `docs/progress_report/` | Round 1 progress report (HTML source and PDF) |

## Running

Requires Docker Desktop. Spark and Python run in the `runner` container with fixed resource limits (4 CPUs, 4 GB), Kafka in its own container.

```bash
docker compose build runner
docker compose up -d kafka kafka-ui prometheus grafana
docker compose run --rm runner python scripts/download_data.py          # NYC TLC 2024-01, 2024-02
docker compose run --rm runner python -m unittest discover -s tests -v  # unit tests
```

Experiment pipeline:

```bash
# Pilot stage A: fixed triggers -> best fixed setting per workload
docker compose run --rm runner python scripts/make_run_plan.py --phase pilot --stage fixed
docker compose run --rm runner python scripts/run_plan.py --phase pilot --stage fixed
PYTHONPATH=src python scripts/pilot_summary.py
PYTHONPATH=src python scripts/derive_policy.py       # policy thresholds by a pre-defined rule

# Pilot stage B: adaptive policy variants (alpha 0.2 / 0.5 / 0.8)
docker compose run --rm runner python scripts/make_run_plan.py --phase pilot --stage adaptive
docker compose run --rm runner python scripts/run_plan.py --phase pilot --stage adaptive
PYTHONPATH=src python scripts/pilot_b_summary.py     # cost per alpha against the best fixed trigger

# Freeze, then the main experiment (resumable) and the analysis
docker compose run --rm runner python scripts/freeze_params.py
docker compose run --rm runner python scripts/make_run_plan.py --phase main
docker compose run --rm runner python scripts/run_plan.py --phase main
docker compose run --rm runner python scripts/analyze.py
```

A single run: `docker compose run --rm --service-ports runner python scripts/run_experiment.py --phase check --workload bursty --strategy adaptive --seed 1`. With `--service-ports` the Spark UI (http://localhost:4040) and the metrics endpoint for Grafana (http://localhost:3000) are reachable; Kafka UI is at http://localhost:8080. `python scripts/make_timeline.py --run <run_id>` renders a run's event log as an HTML timeline.

Each run recreates the Kafka topic, checkpoint and Delta table, starts a fresh JVM, warms it up, replays the seeded schedule, and afterwards checks lost/duplicated `event_id`s and compares per-zone aggregates with a batch job over the same records. Runs failing any check are marked `valid: false` and excluded from the analysis.

## Data

NYC Taxi & Limousine Commission yellow taxi trip records, January–February 2024 (https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Not stored in the repository; `scripts/download_data.py` downloads them.
