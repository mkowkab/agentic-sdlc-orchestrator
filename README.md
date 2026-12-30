# Agentic SDLC Orchestration System (URL Shortener)

A containerized, DAG-driven SDLC orchestration engine built with **Java 26**, **Maven**, **Jackson**, and **JUnit 5**. It coordinates multi-stage software delivery workflows across `GREENFIELD`, `BROWNFIELD`, and `AMBIGUOUS` scenarios using an explicit dependency graph, entry/exit gates, bounded retries, fallback and rollback paths, human-gate approvals, safe-stop controls, dynamic re-planning, policy guardrails, and JSON/JSONL audit observability.

## Architecture Overview

- **DAG State Machine & Execution Engine:** Validates workflow graphs (cycle detection and topological ordering) and executes sequential and parallel paths with synchronization points, entry/exit gates, and cross-stage context and decision lineage.
- **CLI & Runner (`OrchestratorRunner`):** Accepts scenario and resilience flags (`--reject-gates`, `--fail-node`), drives orchestration runs, computes reliability metrics, and persists run artifacts.
- **Policy Guardrails & Controlled Autonomy:** Enforces security, compliance, and change-control guardrails alongside human approval checkpoints for high-impact actions so agents execute within defined boundaries while humans retain oversight.
- **Dynamic Re-Planning & Resilience Controls:** Supports bounded retries, fallback paths, workflow rollback, safe-stop termination (`SAFE_STOPPED`), and dynamic re-planning when upstream outputs change.
- **Persistence & Observability (`WorkflowPersistenceStore`):** Writes both a structured state snapshot (`run-state.json`) and an append-only event stream (`audit-trail.jsonl`) per run under `data/runs/<runId>/`.
- **Containerized Runtime:** Multi-stage `Dockerfile` builds and tests with Maven and Java 26, then runs a slim Java 26 runtime image as a non-root user via `docker-compose.yml` with host-mounted run artifacts.

## Three Scenarios: Decomposition, Orchestration & Validation

### 1. `GREENFIELD` (New URL Shortener Service & Features)
- **Decomposition:** Breaks requirements (core APIs, analytics, reliability) into ordered DAG tasks from specification and architecture through implementation, testing, documentation, and release readiness.
- **Orchestration:** Executes stages in topological order with entry/exit gates and supports node failure injection (`--fail-node test-shortener`) to exercise bounded retries and `WORKFLOW_ROLLBACK`.
- **Validation:** Verifies unit/integration test results, audit event ordering, retry/rollback counts, and terminal state consistency in `run-state.json`.

### 2. `BROWNFIELD` (Enhancements, Refactors & Bug Fixes)
- **Decomposition:** Identifies impacted modules, services, APIs, and data flows before generating targeted enhancement and regression tasks.
- **Orchestration:** Runs compatibility checks, human-approval gates, and transient failure retries (`NODE_RETRY_SCHEDULED` -> recovery -> `COMPLETED`) with preserved decision lineage.
- **Validation:** Confirms regression safety, policy compliance checks, and updated metrics (`successRate`, `totalRetries`, `mttrMillis`, `endToEndLatencyMillis`).

### 3. `AMBIGUOUS` (Underspecified / Unclear Requirements)
- **Decomposition:** Detects ambiguous or conflicting inputs and normalizes them into explicit clarification and risk-assessment tasks before implementation proceeds.
- **Orchestration:** Surfaces human-in-the-loop approval gates; when paired with `--reject-gates`, records `HUMAN_GATE_REJECTED`, increments `policyViolationsBlocked`, and transitions safely to `SAFE_STOPPED` without executing downstream nodes.
- **Validation:** Confirms blocked transitions never advance past failed gates and that `audit-trail.jsonl` captures the rejection rationale and terminal safe-stop event.

## Local Maven Commands

```bash
mvn test
mvn -B test
mvn -B clean test
