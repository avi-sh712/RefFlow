# RefFlow

RefFlow is a local Python DAG orchestrator. Define synchronous tasks, declare dependencies, and inspect each outcome after a run. The runner executes one task at a time in the calling process. An optional recovery agent can suggest a fix or select an author-approved recovery action. Priority scheduling, durable recovery, and verified source patches are on the roadmap.

## What a DAG orchestrator does

A directed acyclic graph (DAG) describes work as tasks joined by one-way dependencies. “Acyclic” means following the arrows can never lead back to the starting task. A DAG is a reusable definition. A run is one execution of that definition with its own inputs, task attempts, and outputs. Like Apache Airflow, RefFlow would let authors declare the workflow in Python and leave the order of execution to a scheduler. [Airflow DAG concepts](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html)

Consider a daily invoice report. Reading invoices and reading exchange rates can run in parallel. Building the report requires both results. If the report script fails, the orchestrator can preserve the two inputs and hold publication until a new attempt succeeds.

~~~text
Read invoices ──────┐
                    ├── Build report ── Publish report
Read exchange rates ┘
~~~

The planned AI agent adds a recovery option when repeating the same command would repeat the same error. If the report script expects a column called 'currency' and the input contains 'currency_code', an agent could identify the failing lookup, suggest a mapping, and show a test using a small fixture. A person or a configured repair policy determines whether the mapping is correct. The scheduler decides when the repaired task is eligible to run.

## Run the first workflow

From this checkout on Windows, use Python 3.11 or newer.

~~~powershell
py -m venv .venv
.\.venv\Scripts\python -m pip install -e .
.\.venv\Scripts\python examples/invoice_report.py
.\.venv\Scripts\python -m unittest discover -s tests -v
~~~

The example reads an amount and a conversion rate from separate files. Its report task waits for both reads and prints an invoice total of 125.00 USD. Each run gets a unique ID. Run results live in memory.

To define your own workflow, pass a zero-argument function to each task.

~~~python
from refflow import DAG, LocalRunner

dag = DAG("daily_report")
read = dag.python("read", lambda: print("Reading invoices"))
report = dag.python("report", lambda: print("Building report"))
dag.depends(report, on=[read])

run = LocalRunner().run(dag)
print(run.state, run.tasks["report"].state)
~~~

A task succeeds when its callable returns normally. An exception marks the task failed, blocks its descendants, and leaves independent tasks eligible to run. Inspect a failed task's error through run.tasks[name].error. Functions can read or write any local file their Python code understands.

## Enable the recovery agent

Set `OPENAI_API_KEY` and `REFFLOW_AI_MODEL` in the environment when ready. Choose an OpenAI model available to your account that supports Chat Completions with JSON object output. Configuration is read only when an opted-in run encounters a task exception.

~~~python
from refflow import DAG, LocalRunner, RecoveryAgent

dag = DAG("prices")

def read_prices():
    with open("prices.csv", encoding="utf-8") as stream:
        print(stream.readline())

dag.python("read_prices", read_prices, ai_hint="Reads a CSV header from prices.csv")
run = LocalRunner(agent=RecoveryAgent()).run(dag)
task = run.tasks["read_prices"]
if task.advice:
    print(task.advice.action, task.advice.fix)
if task.agent_error:
    print(task.agent_error)
~~~

On failure the agent sends the task name, author-provided hint, exception type, innermost line number, and allowed actions to OpenAI. Use shareable text for names and hints. The error message, file contents, and source code stay local. Python tasks execute with the process's environment and should be trusted.

Suggestions are the default. Set `retry_safe=True` on a repeatable task to allow one retry, or pass `fallback=your_function` to authorize a local fallback. Describe when the fallback fits in `ai_hint`. Each failed task gets at most one model call and one recovery attempt. A successful recovery releases dependent tasks. Inspect `attempts`, `first_error`, and `advice` on the task result. A missing key, provider error, or unsuccessful recovery preserves the failed state. Model suggestions are for review. Validating and applying source edits is a future milestone.

## How RefFlow compares

| Established capability | RefFlow today | Priority for this project |
| --- | --- | --- |
| Airflow schedules runs, stores task state, and exposes execution history through an API and UI. [Architecture](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html) | Run synchronously from Python and inspect in-memory results. | Build a durable attempt store, restart recovery, and a bounded priority queue before scaling to multiple workers. |
| Prefect deployments support schedules, event triggers, cancellation, and infrastructure work pools. [Deployments](https://www.prefect.io/docs/v3/concepts/deployments) | The calling process owns the run. | Add local submission, scheduling, timeout and cancellation first. Remote execution follows later. |
| Dagster models assets, dependencies, and asset checks. [Assets](https://dagster.io/docs/guides/build/assets) | Task dependencies are explicit. File handling belongs to the callable. | Start with declared file inputs, output validation, and per-run isolation. Add an asset catalog if users need lineage. |

## Step-by-step build plan

### Future improvements for high-scale workloads

In `0.1.0a2`, each call to `LocalRunner.run(dag)` executes one task at a time and keeps run state in memory. A task can already stream a large file or submit a database query. If it submits an external job, the task must wait for that job to finish before returning success. Running many independent tasks or prioritizing work across runs requires the scheduler and workers proposed below. RefFlow has no published throughput benchmark yet.

Consider a retailer processing one orders file per store. Each store can validate its file and calculate a subtotal independently. The daily report must wait for every expected subtotal. The proposed execution model would give each store a separate output path for that run, queue only tasks whose inputs are ready, and let available workers claim them. An interrupted run could then resume from the missing subtotals.

| Implementation order | Proposed feature | How to verify it |
| --- | --- | --- |
| 1 | **Durable runs and outputs.** Record attempts in SQLite and commit a reference to each completed output. Key outputs by run and task so concurrent reports cannot overwrite each other. | Interrupt a daily run, restart it, and check that the final report uses each store's completed subtotal exactly once. |
| 2 | **Bounded parallelism and priority.** Schedule ready tasks across runs. Limit worker slots globally and by resource, age waiting tasks, and pause new submissions when the queue is full. | Submit an urgent report during a backfill. Check that it gets the next eligible slot, the backfill still advances, and neither exceeds the database connection budget. |
| 3 | **Distributed workers.** Add a shared transactional store, renewable task leases, and versioned task entry points that workers can load. Put large outputs in object storage and pass references through the queue. | Stop a worker mid-task. Verify that a replacement can retry repeatable work and that a late result from the original worker cannot replace the accepted output. |
| 4 | **Operational visibility.** Expose queue depth, oldest waiting task, worker utilization, and per-attempt logs. Use the load tests in step 9 to publish throughput and wait times for each workload. | Compare a wide graph with a long dependency chain as workers are added. Measure which workload benefits and where throughput stops improving. |
| 5 | **Bounded AI recovery.** Move diagnosis to a separate queue with provider rate limits and per-run budgets. Group repeated failures by task revision and error signature for operator review. | Simulate a provider outage across many failed tasks. Check that healthy branches keep moving, model calls stay within budget, and operators can inspect the original failures. |

### 1. Make the public API importable

Create pyproject.toml and a src/refflow package. Start with DAG, Task, LocalRunner, and RunResult, and expose the author-facing names from refflow. Keep graph construction free of task execution. Give the CLI a console entry point that calls the same engine as the library. Define supported Python versions and operating systems before setting up CI.

**First check.** Install the project in a fresh virtual environment, change to a directory outside the checkout, and import the public API. Importing a workflow must neither start a worker nor ask for credentials.

### 2. Validate the graph before starting work

Give every task a unique ID. Store incoming dependency counts and a list of children for each task. Use topological sorting to validate the whole graph in time proportional to tasks plus edges. Reject duplicate IDs, missing parents, cycles, and conflicting output declarations with an error that names the affected tasks. Freeze the validated definition and record its revision when creating a run.

**First check.** Cover a chain, a diamond, disconnected branches, and a cycle. In the diamond, the join must become ready exactly once, after both parents succeed. Invalid graphs must fail before any task runs.

### 3. Run one workflow locally, end to end

Implement Python callable and subprocess runners. Give each attempt an ID, capture its output and exit status, and enforce timeout and cancellation on the process tree. Pass command arguments individually. Stage outputs per attempt, verify the declared files exist, and publish a manifest only after success. Resolve downstream inputs through that manifest. Keep a run's files separate from every other run's files.

**First check.** Execute the invoice example, then run two copies simultaneously. Verify that each reads its own file. Kill a task halfway through writing an output and confirm that its child cannot consume the partial file.

### 4. Persist state and make restart behavior explicit

Use SQLite on local disk for DAG revisions, runs, dependencies, task instances, attempts, artifact manifests, and state transitions. Use one scheduler writer initially. Claim a ready task and record the attempt in one transaction. Accept completion only from the active attempt. Commit success and its output manifest together. Rebuild the ready queue from durable state after restart.

Give each running attempt a renewable lease. If a worker disappears, mark the attempt lost. A crash after an external side effect can leave its outcome unknown. Allow automatic replay only for tasks declared safe to repeat or protected by a stable idempotency key. Hold other tasks for review. Persist retry counts and backoff deadlines across restarts.

**First check.** Stop the engine just before dispatch, during a write, and after an external effect but before acknowledgment. Restart it. Verify that completed tasks stay complete, stale results cannot overwrite newer attempts, and uncertain side effects are visible to the operator.

### 5. Schedule many DAGs with priority

Add a registry of named DAG revisions and a submit operation that returns a run ID immediately. Let a submitted run override its DAG's default priority. Choose among dependency-ready tasks from all runs using effective run priority, then FIFO sequence. Increase waiting tasks' effective priority over time to prevent starvation. A high-priority submission gets the next available eligible slot. Running work keeps its slot.

Bound the global worker count, active runs per DAG, and concurrent tasks per run. Index ready tasks and retry deadlines, fetch claims in bounded batches, and wake children on parent completion. Support manual submission first. Then add UTC interval schedules with a unique key per DAG and scheduled instant. Define missed-tick behavior explicitly, with coalescing as the default and bounded backfill on request.

**First check.** With one busy worker, queue low- and high-priority runs and inspect dispatch order when the worker frees up. Repeat under continuous high-priority arrivals to verify aging. Verify that restarting the scheduler cannot duplicate a scheduled run.

### 6. Give operators a way to see and recover runs

Build CLI commands for validate, register, submit, status, logs, cancel, and resume. Include the DAG revision, run ID, task ID, and attempt number in structured events. A failed task holds its descendants while independent branches finish. Resume creates a new attempt and releases descendants when dependencies succeed. Cancellation stops new claims and records which in-flight tasks actually terminated.

**First check.** From a fresh terminal, submit a DAG, locate a failing task from the run ID, inspect its stderr, and resume it. Verify that a successful sibling retains its attempt ID and output.

### 7. Add opt-in agents and API-key setup

Define a provider interface for diagnosis and patch proposals. Ship one provider adapter as an optional package extra. The proposed refflow auth login command asks for the provider and reads its API key with hidden input. Offer session-only use or storage in the OS credential store. For unattended jobs, resolve credentials from an environment variable. If AI is enabled without a key, show setup instructions and preserve the failed run for manual recovery.

Scope credentials to the provider client. Remove provider keys from worker environments, logs, database records, and prompts. Show which source excerpts and redacted logs will leave the machine. Bound model calls, time, and spend per run. Treat file contents and stderr as untrusted data.

**First check.** Run the full local engine with no key. Exercise the agent with a fake provider, a revoked key, a timeout, and a log containing a planted secret. Verify that the secret never reaches the provider payload or logs.

### 8. Diagnose, propose, test, and resume

Classify a failure before invoking an agent. Retry a transient failure under its configured limit. For a script error, capture the exact source revision, failing line, redacted traceback, and declared input schema. Ask the agent for a diagnosis, a minimal diff, and a regression test. Show the evidence beside the diff. Missing credentials, corrupt inputs, or ambiguous business rules should produce an actionable explanation.

Start with suggestions. Add an explicit apply action that creates a run-specific repair revision and checks the source hash before applying the diff. Validate changed paths against the task's allowed source files. Run candidate code only in a restricted test environment with fixture data, resource limits, no provider key, and network access disabled. Where isolation is unavailable, keep the proposal available for review. Require the original failing fixture and existing regression suite to pass.

On acceptance, record the diff, validation result, and parent revision. Retry only the failed task under the repair revision, reusing verified upstream artifacts. Keep the original DAG revision available for rollback. Permit unattended application only when explicitly enabled for eligible, repeatable tasks with passing checks. Cap repair attempts and return control to the operator when the cap is reached.

**First check.** Break the invoice parser on a known fixture. Confirm that a valid repair unblocks publication once. Exercise a stale diff, a patch that weakens a test, and a plausible change that yields the wrong amount. Verify that independent, immutable acceptance tests catch incorrect output.

### 9. Measure reliability and capacity before making performance claims

Run unit tests on state transitions, property tests on randomly generated DAGs, integration tests on real subprocesses, and crash-recovery tests against on-disk SQLite. Use a controllable clock for priority aging, retries, and leases. Run the public example against every advertised Python version and OS. Turn each confirmed production bug into a regression fixture.

Benchmark three different pressures on documented hardware. Use a deep chain for scheduling overhead, wide fan-out/fan-in for ready-queue bursts, and thousands of short DAG runs for contention. Record task starts per second, p95 ready-to-start latency by priority, peak memory, database growth, and restart time. Publish workload size and worker limits with the results. Set capacity targets from the intended workload, then gate releases on those targets and the correctness invariants above.

### 10. Package, rehearse, and publish

1. Confirm a usable PyPI distribution name and choose a license. Keep the Python import refflow if the distribution needs a different name. Declare the build backend, version, Python requirement, README, license, CLI entry point, and AI extra in pyproject.toml. [Python packaging tutorial](https://packaging.python.org/en/latest/tutorials/packaging-projects/)
2. From a clean release checkout with build and twine installed, run the checks below. Inspect both archives for the package, metadata, and license. Install the wheel and source archive separately into clean environments and execute the README workflow outside the repository.

   ~~~sh
   python -m build
   python -m twine check dist/*
   ~~~

3. Configure separate TestPyPI and PyPI Trusted Publishers for the release repository, workflow filename, and corresponding deployment environments. Grant the publishing job permission to obtain an OIDC token. Build the release artifacts once and record their hashes. [PyPI Trusted Publishing](https://docs.pypi.org/trusted-publishers/)
4. Publish those artifacts to TestPyPI. In a clean environment, install baseline dependencies from PyPI, then install the exact candidate version from TestPyPI with --no-deps. Exercise import, CLI entry point, the invoice DAG, and optional agent setup using a fake provider.
5. Promote the same verified artifacts to PyPI after release approval. Install the exact published version from PyPI in a new environment and rerun the smoke test. Publish measured limits, supported platforms, and release notes. If a release is defective, yank that version when appropriate, fix the regression, and publish a new version.

## After the local release

Keep execution, state storage, artifact storage, and AI providers behind separate interfaces. Start the next phase with a Docker executor for reproducible environments. Add Kubernetes Jobs when task placement needs multiple hosts. Before adding multiple schedulers, introduce a shared transactional state store and test competing claims, lost workers, and late completions.

AWS, GCP, and Azure adapters can then provide managed job execution, object storage, and workload identity. Run the same dependency, priority, cancellation, and recovery contract tests against each adapter. Choose the first cloud integration from measured user workloads and publish its supported capabilities alongside the local runner's.
