# Cloud, Database & DevOps Extension — Multi-Role Positioning

This extends the base roadmap so the same project demonstrates SDE, Cloud, DevOps, and AIOps competency simultaneously — one codebase, four resume angles.

---

## 1. Cloud concepts to actually use (AWS + LocalStack)

You do NOT need to run this permanently on real AWS — that costs money. The pattern used by real teams is: **develop and test against LocalStack, deploy the same Terraform/code to real AWS only for a final demo or short-lived showcase.**

| AWS service | Role in your project | LocalStack support |
|---|---|---|
| **ECS Fargate** | Runs the orchestrator + worker containers | Yes (community edition covers ECS reasonably) |
| **RDS (Postgres)** | Task state store in production | Partial — often easier to run real Postgres in a container even inside LocalStack setups; use RDS only for the real-AWS demo |
| **ECR** | Container registry for your Docker image | Yes |
| **S3** | Store task execution logs / artifacts long-term | Yes, excellent support |
| **SQS** | Optional: decouple scheduler from worker pool via a queue instead of direct dispatch | Yes, excellent support |
| **CloudWatch Logs/Metrics** | Centralized logging and metrics for the orchestrator | Partial in LocalStack; fine for real AWS demo |
| **IAM** | Least-privilege roles for ECS tasks, S3 access, RDS access | Yes |
| **Secrets Manager** | Store DB credentials instead of plaintext env vars | Yes |
| **Lambda** (optional, AIOps angle) | Run the failure-prediction model as a Lambda instead of embedding it in the orchestrator — shows event-driven cloud thinking | Yes |

**How to use LocalStack in practice**:
```bash
pip install localstack
localstack start -d
# Terraform points at LocalStack's endpoint instead of real AWS
terraform apply -var="use_localstack=true"
```
Your Terraform config uses an `endpoints` block that switches between LocalStack (`http://localhost:4566`) and real AWS based on a variable. This is a genuinely good interview talking point: *"I built infra-as-code that runs identically against LocalStack for dev/CI and real AWS for production — same Terraform, different endpoint."*

**In CI (GitHub Actions)**: spin up LocalStack as a service container, run your integration tests against it, tear it down. This means your CI never touches real AWS and costs nothing to run on every PR.

---

## 2. Showcasing database depth (Postgres)

Don't just use Postgres as a dumb key-value store — deliberately show you understand relational design and operations:

- **Schema design**: proper normalized tables — `dags`, `tasks`, `task_runs`, `dependencies` — with foreign keys, not one giant JSON blob
- **Indexing**: add indexes on columns you actually query (`task_runs.status`, `task_runs.dag_id`), and be able to explain *why* via `EXPLAIN ANALYZE`
- **Migrations**: use `Alembic` (SQLAlchemy's migration tool) — this alone signals production maturity, since "I hand-edit the schema" is a junior tell
- **Connection pooling**: use `SQLAlchemy`'s pool settings correctly — this matters once you have concurrent workers all hitting the same DB
- **Transactions**: wrap task-state updates in transactions so a crash mid-update can't leave a task in an inconsistent state
- **Backup/restore demo**: show `pg_dump`/`pg_restore` working — a small thing, but a real DBA/ops concern that most portfolio projects skip entirely

If you want extra credit: add a read replica story — writes go to primary, the dashboard reads from a replica. Even simulating this locally with two Postgres containers shows you understand read/write separation, a very common real-world pattern.

---

## 3. DevOps / GitHub deployment showcase

- **Branch strategy**: protected `main`, PRs required, CI must pass before merge
- **GitHub Actions workflows**:
  - `ci.yml` — lint, test (matrix across OS/Python versions), build Docker image
  - `deploy.yml` — on tag push (`v*`), build + push to ECR, run `terraform apply`
- **Infrastructure as Code**: all AWS resources defined in Terraform, checked into the repo — nothing clicked manually in the AWS console. This is the single biggest signal for DevOps roles specifically.
- **Secrets management**: GitHub Actions secrets for AWS credentials, never hardcoded, never committed
- **Containerization**: multi-stage `Dockerfile` (build stage + slim runtime stage) — shows you understand image size optimization, not just "it works"
- **Environments**: separate `dev` (LocalStack) and `prod` (real AWS) Terraform workspaces or `.tfvars` files
- **Release process**: semantic version tags, auto-generated release notes, changelog

---

## 4. How the same project maps to each role

### SDE (Software Development Engineer)
Focus the narrative on: DSA depth (graph theory, topological sort, cycle detection), clean API/class design, test coverage, and system design tradeoffs (why Kahn's over DFS-based topo sort, why asyncio over threading).
**Resume bullet example**: *"Built a DAG orchestration engine implementing Kahn's algorithm for dependency resolution, with 90%+ test coverage and crash-resilient state persistence."*

### Cloud Engineer
Focus on: Terraform/IaC, multi-service AWS architecture (ECS, RDS, ECR, S3, IAM), LocalStack-based dev workflow, cost-awareness (Fargate vs EC2 tradeoffs you can discuss).
**Resume bullet example**: *"Designed and deployed a containerized orchestration service on ECS Fargate with RDS Postgres backend, using Terraform for fully reproducible infrastructure across LocalStack (dev) and AWS (prod) environments."*

### DevOps Engineer
Focus on: CI/CD pipeline design, GitHub Actions matrix testing, Docker multi-stage builds, IaC-driven deployment, secrets management, environment separation.
**Resume bullet example**: *"Implemented a full CI/CD pipeline (GitHub Actions) with cross-platform test matrix, automated Docker builds, and Terraform-driven deployment to AWS, achieving zero manual infrastructure changes."*

### AIOps Engineer
Focus on: the failure-prediction model, anomaly detection on execution telemetry, the self-healing remediation loop, and — critically — your evaluation methodology (precision/recall, MTTR before/after).
**Resume bullet example**: *"Built an AIOps layer using scikit-learn to predict task failures from execution telemetry, reducing manual intervention by [X]% in controlled test runs through automated retry/reroute remediation."*

---

## 5. One important caution

Don't try to cram all four narratives into one resume bullet — that reads as unfocused. Instead, **keep one GitHub repo with the full project**, but write 2-3 different resume bullets and pick whichever 1-2 are most relevant depending on which role you're applying to. The README should mention all of it; your resume should be selective.
