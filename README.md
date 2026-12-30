# Agentic SDLC Orchestration System (URL Shortener)

A containerized, DAG-driven SDLC orchestration engine built with **Java 26**, **Maven**, **Jackson**, and **JUnit 5**. It models multi-stage software delivery workflows across `GREENFIELD`, `BROWNFIELD`, and `AMBIGUOUS` scenarios with deterministic graph validation, bounded retries, rollbacks, human-gate approvals, safe-stop handling, and full JSON/JSONL audit observability.

## Architecture Overview

- **DAG State Machine & Execution Engine:** Validates workflow graphs (cycle detection and topological ordering) and executes nodes according to scenario rules, retry budgets, rollback targets, and human-approval gates.
- **CLI & Runner (`OrchestratorRunner`):** Accepts scenario and execution flags, drives orchestration runs, computes reliability metrics, and coordinates persistence.
- **Persistence Layer (`WorkflowPersistenceStore`):** Writes both a structured state snapshot (`run-state.json`) and an append-only event stream (`audit-trail.jsonl`) per run under `data/runs/<runId>/`.
- **Observability & Metrics:** Tracks `successRate`, `totalRetries`, `totalRollbacks`, `mttrMillis`, `endToEndLatencyMillis`, and `policyViolationsBlocked` alongside chronological audit events.
- **Containerized Runtime:** Multi-stage `Dockerfile` builds and tests with Maven and Java 26 in stage 1, then runs a slim Java 26 runtime image as a non-root user via `docker-compose.yml` with host-mounted run artifacts.

## Supported Scenarios & Resilience Paths

| Scenario / Mode | Purpose | Expected Behavior & Terminal / Resilience Signals |
| :--- | :--- | :--- |
| `GREENFIELD` | New service/feature workflow from spec through testing | Executes DAG stages in topological order; supports node failure injection (`--fail-node <nodeId>`) to test retry exhaustion and `WORKFLOW_ROLLBACK`. |
| `BROWNFIELD` | Existing codebase integration & migration workflow | Exercises compatibility checks, gate approvals, and transient node retries (`NODE_RETRY_SCHEDULED` -> recovery -> `COMPLETED`). |
| `AMBIGUOUS` | Unclear scope / ambiguous requirements flow | Surfaces ambiguity/clarification gates; when paired with `--reject-gates`, records `HUMAN_GATE_REJECTED`, increments `policyViolationsBlocked`, and transitions to `SAFE_STOPPED`. |

## Local Maven Commands

```bash
mvn test
mvn -B test
mvn -B clean test
```

## Docker Usage

```bash
docker compose build
docker compose run --rm -e SCENARIO=BROWNFIELD orchestrator
docker compose run --rm -e SCENARIO=AMBIGUOUS -e RUNNER_ARGS="--reject-gates" orchestrator
docker compose run --rm -e SCENARIO=GREENFIELD -e RUNNER_ARGS="--fail-node test-shortener" orchestrator
docker compose down --remove-orphans
```

## JSON & JSONL Audit Artifacts

Each run under `data/runs/<runId>/` writes:

- `run-state.json`: Final workflow status, node states, gate decisions, audit trail, and reliability metrics.
- `audit-trail.jsonl`: Append-only JSON Lines stream of serialized `AuditEvent` records.
