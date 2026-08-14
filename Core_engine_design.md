
# Self-Healing DAG Orchestrator — Full Build Roadmap

A lightweight, pip-installable DAG orchestrator with an AIOps layer for predictive failure detection and self-healing remediation. Positioned as "Airflow, but small, and it learns from its own failures."

---

# Architectural diagram:
<img width="1440" height="880" alt="image" src="https://github.com/user-attachments/assets/95211963-849f-4d3a-8d24-573608e5c733" />

## 1. Tech stack

| Layer | Choice | Why |
|---|---|---|
| Core language | Python 3.10+ | Ecosystem fit, easiest for ML integration, matches Airflow's audience |
| DAG modeling | Custom adjacency-list graph + `networkx` (optional, for validation) | You build the graph logic yourself (this is the point), `networkx` only as a sanity-check during dev |
| Scheduler | Custom Kahn's-algorithm implementation | Core CS content of the project |
| Concurrency | `asyncio` (default) with optional `multiprocessing` executor | `asyncio` is cross-platform and lightweight; avoids OS-specific process quirks |
| State store | SQLite (default) / PostgreSQL (optional, via `SQLAlchemy`) | SQLite = zero-setup "lightweight" story; Postgres = production upgrade path |
| CLI | `click` or `typer` | Clean command definitions, auto-generates `--help` |
| API (optional, phase 6+) | `FastAPI` | If you want a REST layer for status queries / triggering DAGs |
| Task retry/backoff | Custom, `tenacity` as reference implementation | Build your own so you understand it; `tenacity` is a good study reference |
| Logging | Python `logging` + structured JSON logs | Needed as training data for the AI layer later |
| Observability dashboard | `Grafana` reading from SQLite/Postgres, or a simple `Streamlit` app | Streamlit is faster to stand up for a portfolio demo |
| AI layer | `scikit-learn` (logistic regression / isolation forest) | Simple, interpretable, realistic given your data volume — no need for deep learning here |
| Packaging | `pyproject.toml` + `hatchling` build backend | Modern PyPI standard |
| Testing | `pytest` + `pytest-asyncio` | Standard, well-supported |
| CI/CD | GitHub Actions (matrix: ubuntu/macos/windows × Python 3.9-3.12) | Free, proves cross-platform compatibility |
| Containerization | Docker + `docker-compose` (for Postgres/Grafana demo stack) | Lets people spin up a full demo without local setup |
| Docs | `mkdocs-material` or just a strong README | mkdocs if you want a real docs site; README is enough for v1 |

---

## 2. Repository structure

```
dag-orchestrator/
├── src/dagx/                  # package name: dagx (placeholder — pick something unique)
│   ├── __init__.py
│   ├── core/
│   │   ├── graph.py           # adjacency list, cycle detection
│   │   ├── scheduler.py       # Kahn's algorithm, ready-queue logic
│   │   └── task.py            # Task class: id, fn, deps, retries, state
│   ├── execution/
│   │   ├── worker.py          # asyncio worker pool
│   │   └── executor.py        # dispatch loop
│   ├── state/
│   │   ├── models.py          # SQLAlchemy models
│   │   └── store.py           # persistence layer
│   ├── retry/
│   │   └── backoff.py         # retry strategies
│   ├── ai/
│   │   ├── features.py        # feature extraction from execution logs
│   │   ├── predictor.py       # failure prediction model
│   │   └── anomaly.py         # duration/behavior anomaly detection
│   ├── healing/
│   │   └── controller.py      # remediation logic (retry/reroute/escalate)
│   ├── cli.py                 # click/typer CLI entrypoint
│   └── api.py                 # optional FastAPI layer
├── tests/
│   ├── test_graph.py
│   ├── test_scheduler.py
│   ├── test_retry.py
│   └── test_ai.py
├── examples/
│   └── sample_dag.py           # a working example DAG for the README quickstart
├── docker-compose.yml           # postgres + grafana demo stack
├── Dockerfile
├── pyproject.toml
├── README.md
├── LICENSE
└── .github/workflows/ci.yml
```

---

## 3. Phase-by-phase build plan

### Phase 1 — Core graph engine (Week 1)
- Adjacency-list DAG representation
- Cycle detection at DAG registration time (reject invalid DAGs before they ever run)
- Kahn's-algorithm topological sort, returning **execution waves** (groups of tasks that can run in parallel), not just a flat order
- Unit tests: valid DAGs, cyclic DAGs, disconnected DAGs, single-node DAGs
- **Deliverable**: a `DAG` class where `.validate()` and `.execution_order()` work correctly on all standard graph-theory edge cases

### Phase 2 — Execution + state persistence (Week 2)
- `asyncio`-based worker pool that consumes tasks wave by wave
- Task states: `pending → running → success/failed`
- SQLite persistence layer (SQLAlchemy models) — orchestrator must survive a process restart mid-DAG without losing state
- **Deliverable**: run a real multi-task DAG end to end, kill the process mid-run, restart, and see it resume correctly

### Phase 3 — Retry & failure handling (Week 3)
- Exponential backoff with jitter
- Max-retry limits per task
- Downstream propagation: if task A fails, all tasks depending on A get marked `skipped`, not silently ignored
- **Deliverable**: a DAG with an intentionally-failing task correctly cascades skip-state downstream and stops retrying after the limit

### Phase 4 — CLI + observability (Week 4)
- CLI commands: `dagx run <file>`, `dagx status <dag_id>`, `dagx list`
- Structured JSON logging per task run: duration, exit code, timestamp, retry count, resource usage if available
- This log data is your **training set** for Phase 5 — don't skip structured logging, it's the foundation of the AI layer
- **Deliverable**: run 50-100 synthetic DAG executions (mix of success/failure/varying duration) to generate a real dataset

### Phase 5 — AI layer (Weeks 5-6)
- Feature extraction from logs: task duration history, time-of-day, upstream failure rate, retry count so far
- Failure predictor: logistic regression or isolation forest, trained on your synthetic/collected data
- Anomaly detector: flag a running task if its duration exceeds historical p95 significantly
- **Be honest in your README about data limitations** — note that the model is trained on synthetic/bootstrapped data and describe what real production data would improve
- **Deliverable**: a `predict_failure(task)` function returning a probability, and `is_anomalous(task, current_duration)` returning a bool

### Phase 6 — Self-healing controller (Week 7)
- Remediation policy engine: map failure signature → action
  - OOM-like failure → retry with more allocated resources (simulate this if you don't have real resource limits)
  - Timeout → retry with extended timeout
  - Repeated identical failure → stop retrying, escalate (log/alert) instead of burning retries
- Circuit breaker: if a task type fails repeatedly across DAG runs, pause scheduling of dependent tasks
- **Deliverable**: demo showing a DAG with injected failures being auto-remediated, with before/after metrics (e.g., "manual intervention needed: 0" vs a baseline run without the healing layer)

### Phase 7 — Optional API + dashboard (Week 8)
- FastAPI layer exposing `/dags`, `/dags/{id}/status`, `/tasks/{id}/logs`
- Streamlit or Grafana dashboard: DAG health, prediction accuracy over time, MTTR before/after AI layer
- **Deliverable**: a live dashboard you can screen-record for your portfolio/resume

### Phase 8 — Packaging & PyPI release (Week 9)
- `pyproject.toml` with proper metadata, entry points, optional extras (`pip install dagx[ai]` for the ML dependencies)
- Full test suite passing via `pytest`
- GitHub Actions CI: test matrix across OS and Python versions
- Publish to TestPyPI first, verify install works clean in a fresh venv, then publish to real PyPI
- **Deliverable**: `pip install dagx` works for a stranger on a fresh machine

### Phase 9 — Docs & deployment polish (Week 10)
- README with: problem statement, architecture diagram, quickstart, comparison table vs Airflow (be honest about scope), example DAG
- `docker-compose.yml` so people can spin up the full stack (orchestrator + Postgres + Grafana) with one command
- Tag a clean `v1.0.0` release on GitHub with release notes
- **Deliverable**: someone can go from "never heard of this" to "running a demo DAG with the dashboard open" in under 10 minutes

---

## 4. Testing strategy (run throughout, not just at the end)

- **Unit tests**: graph logic, cycle detection, retry/backoff math — these should be deterministic and fast
- **Integration tests**: full DAG execution end to end, including simulated failures
- **Chaos tests**: kill the orchestrator process mid-run and verify state recovery (this is a genuinely impressive thing to demo in an interview)
- **Model evaluation**: track precision/recall of your failure predictor on held-out data — even simple metrics show you understand ML evaluation, not just ML fitting

---

## 5. How to demonstrate impact (this matters more than the code)

Be ready to show, ideally with actual numbers from your own test runs:
- Time-to-recovery with the healing layer on vs off
- False-positive rate of the failure predictor
- Number of manual interventions needed across N DAG runs, with vs without AI layer

This turns the project from "I built a thing" into "I built a thing and validated that it works" — the difference that actually gets noticed in interviews.
