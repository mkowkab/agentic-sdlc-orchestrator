# Agentic SDLC Orchestration System (URL Shortener)

A containerized, DAG-driven SDLC orchestration engine built with **Java 26**, **Maven**, **Jackson**, and **JUnit 5**, paired with a zero-dependency web dashboard (`com.sun.net.httpserver.HttpServer`). It coordinates multi-stage software delivery workflows across `GREENFIELD`, `BROWNFIELD`, and `AMBIGUOUS` scenarios using an explicit dependency graph, entry/exit gates, bounded retries, fallback and rollback paths, human-gate approvals, safe-stop controls, dynamic re-planning, policy guardrails, and JSON/JSONL audit observability.

## Architecture Overview

- **DAG State Machine & Execution Engine:** Validates workflow graphs (cycle detection and topological ordering) and executes sequential and parallel paths with synchronization points, entry/exit gates, and cross-stage context and decision lineage.
- **CLI & Runner (`OrchestratorRunner`):** Accepts scenario and resilience flags (`--reject-gates`, `--fail-node`), drives orchestration runs, computes reliability metrics, and persists run artifacts.
- **Web Dashboard (`DashboardServer` & `dashboard.html`):** Built on JDK's `HttpServer` with zero extra runtime dependencies, serving `src/main/resources/dashboard.html` from the classpath and exposing `/api/runs`, `/api/run/<runId>`, and `/api/run/<runId>/audit` backed by `data/runs/<runId>/`.
- **Policy Guardrails & Controlled Autonomy:** Enforces security, compliance, and change-control guardrails alongside human approval checkpoints for high-impact actions so agents execute within defined boundaries while humans retain oversight.
- **Dynamic Re-Planning & Resilience Controls:** Supports bounded retries, fallback paths, workflow rollback, safe-stop termination (`SAFE_STOPPED`), and dynamic re-planning when upstream outputs change.
- **Persistence & Observability (`WorkflowPersistenceStore`):** Writes both a structured state snapshot (`run-state.json`) and an append-only event stream (`audit-trail.jsonl`) per run under `data/runs/<runId>/`.
- **Containerized Runtime:** Multi-stage `Dockerfile` builds and tests with Maven and Java 26, then runs a slim Java 26 runtime image as a non-root user via `docker-compose.yml` with host-mounted run artifacts (`./data/runs:/app/data/runs`) and separate `orchestrator` and `dashboard` services.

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

## API & Schema Definitions

### URL Shortener Operations (`com.orchestrator.shortener.UrlShortenerService`)
- **`shorten(longUrl, customAlias, expiresAt)`** (`POST /api/v1/links` conceptual contract): Validates `http`/`https` scheme and non-blocked host, returns an existing active short link for identical unaliased URLs when available, or generates a Base62 code / validates a custom alias (`[A-Za-z0-9_-]{3,32}`).
- **`resolveRedirect(code, visitorId, referrer)`** (`GET /{code}` conceptual contract): Enforces sliding-window per-client rate limiting, verifies the short code exists and is not expired, records click/visitor/referrer/daily analytics, and returns the target `longUrl`.
- **`getMetadata(code)`** (`GET /api/v1/links/{code}` conceptual contract): Returns the `ShortLinkRecord` metadata (`code`, `longUrl`, `createdAt`, `expiresAt`).
- **`delete(code)`** (`DELETE /api/v1/links/{code}` conceptual contract): Removes a short link by code and clears its normalized URL mapping if present.
- **`analytics(code)`** (`GET /api/v1/links/{code}/analytics` conceptual contract): Returns an immutable `AnalyticsSnapshot` for the requested short code.
- **`executeWithRetry(operationName, maxRetries, action, fallback)`**: Retries transient `RuntimeException` failures up to `maxRetries` times and invokes `fallback` if provided when retries are exhausted.

### Dashboard HTTP Endpoints (`com.orchestrator.app.DashboardServer`)
- **`GET /`**: Serves `src/main/resources/dashboard.html` from the classpath (`Content-Type: text/html; charset=UTF-8`).
- **`GET /api/runs`**: Lists persisted run directories under `dataDir` (`runId`, `hasState`, `hasAudit`) sorted in reverse order.
- **`POST /api/runs`**: Triggers `OrchestratorRunner` with optional query parameters (`scenario`, `rejectGates`, `failNode`) writing to `dataDir` and returns the latest `runId`.
- **`GET /api/run/{runId}`**: Returns the `run-state.json` payload for the specified run ID.
- **`GET /api/run/{runId}/audit`**: Returns the `audit-trail.jsonl` events for the specified run ID.

### Core Schemas
- **`ShortLinkRecord`**:
    - `code` (`String`): Short code or custom alias.
    - `longUrl` (`String`): Validated normalized destination URL.
    - `createdAt` (`Instant`): Creation timestamp (UTC).
    - `expiresAt` (`Instant`, nullable): Optional expiration timestamp (UTC).
- **`AnalyticsSnapshot`**:
    - `code` (`String`): Short code queried.
    - `totalClicks` (`long`): Total redirect count.
    - `uniqueVisitors` (`long`): Distinct non-blank visitor IDs recorded.
    - `clicksByReferrer` (`Map<String, Integer>`): Click count per referrer (or `"direct"` when absent/blank).
    - `clicksByDate` (`Map<LocalDate, Integer>`): Click count per UTC calendar date.

## Final Engineering Summary

### Plan & Rationale
This solution pairs a **deterministic, DAG-based SDLC orchestration engine** (`com.orchestrator.engine`) with a **runnable URL shortener domain service** (`com.orchestrator.shortener`) and a **zero-dependency web dashboard** (`com.orchestrator.app.DashboardServer`). Rather than linear task chaining, every workflow is modeled as a validated Directed Acyclic Graph (cycle detection + topological ordering) supporting parallel execution with join synchronization (`sec-audit` and `test-regression` converging on `sec-compat-gate` in `BROWNFIELD`), explicit entry/exit gates, and controlled autonomy where agents execute multi-step work while humans retain approval and final quality oversight. UI assets live in `src/main/resources/dashboard.html` and are loaded from the classpath so the Java backend stays decoupled from HTML/CSS/JS presentation.

### Key Artifacts
- **Orchestration Core & Dashboard (`app`, `domain`, `engine`, `execution`):**
    - `OrchestratorRunner`: CLI/Docker entry point supporting scenario selection and fault/gate flags (`--reject-gates`, `--fail-node`).
    - `DashboardServer` & `src/main/resources/dashboard.html`: Zero-dependency `HttpServer` dashboard and REST API serving a control bar, KPI strip, interactive DAG visualizer, artifact inspector, and audit log.
    - `WorkflowGraph` & `ScenarioGraphFactory`: Validated DAG definitions for `GREENFIELD`, `BROWNFIELD`, and `AMBIGUOUS` scenarios.
    - `OrchestrationEngine`: Deterministic state machine implementing retries (`NODE_RETRY_SCHEDULED`), rollback (`WORKFLOW_ROLLBACK`), safe-stop (`SAFE_STOPPED`), human gates (`HUMAN_GATE_PENDING`/`APPROVED`/`REJECTED`), dynamic re-planning on upstream changes (`replanFromUpstreamChange`), explicit fallback execution (`applyFallback`), cross-stage context/lineage collection (`collectUpstreamContext`), and policy guardrail enforcement (`enforcePolicyGuardrails`).
    - `SimulatedSdlcExecutor`: Deterministic stage executor with configurable transient failure and hard-failure injection.
- **Persistence & Observability (`persistence`):**
    - `WorkflowPersistenceStore`: Writes per-run state snapshots (`run-state.json`) and append-only event logs (`audit-trail.jsonl`) under `data/runs/<runId>/`, capturing reliability metrics (`successRate`, `totalRetries`, `totalRollbacks`, `mttrMillis`, `endToEndLatencyMillis`, and `policyViolationsBlocked`).
- **Domain Service (`shortener`):**
    - `UrlShortenerService`: Implements Base62 shortening with idempotent URL reuse and custom aliases, redirect resolution with TTL expiration, click/unique-visitor/referrer/daily analytics, open-redirect and scheme validation, per-client sliding-window rate limiting, and bounded retry with fallback (`executeWithRetry`).
- **Tests & Containerization:**
    - JUnit 5 suites across `OrchestrationEngineTest`, `WorkflowGraphTest`, `WorkflowPersistenceStoreTest`, and `UrlShortenerServiceTest`.
    - Multi-stage `Dockerfile` and `docker-compose.yml` defining both `orchestrator` and `dashboard` services (`image: sdlc-url-shortener-orchestrator:java26`, port `8080:8080`, `entrypoint` override for `DashboardServer`, and `./data/runs:/app/data/runs`).

### Validation & Risk Controls
- **Automated Verification:** Unit tests verify DAG cycle detection, topological ordering, parallel join readiness, retry exhaustion and rollback, human-gate rejection and safe-stop, dynamic re-planning invalidation, fallback metadata propagation, upstream lineage collection, policy guardrail blocking, persistence round-tripping, and URL shortener analytics/security/rate-limiting rules.
- **Security & Compliance Guardrails:** Blocks unsafe URL schemes (`javascript:`, non-`http/https`), blocks restricted redirect hosts (`localhost`, `127.0.0.1`, `0.0.0.0`), enforces per-client rate limiting, and halts workflows in `SAFE_STOPPED` when policy checks fail or report secret exposure.

### Assumptions, Limitations & Trade-Offs
- **Assumptions:** Execution runs locally or in Docker with Java 26 and Maven 3.9+. All scenarios run deterministically for repeatable evaluation and audit inspection.
- **Limitations:** `UrlShortenerService` uses thread-safe in-memory concurrent collections rather than an external distributed store (e.g., Redis/PostgreSQL), and `WorkflowPersistenceStore` writes JSON/JSONL files to local disk rather than a centralized observability backend.
- **Trade-Offs:** Self-contained in-memory domain storage, zero-dependency `HttpServer` + classpath HTML asset delivery, and file-based JSON/JSONL audit persistence optimize for portability, zero external infrastructure, fast `mvn test` cycles, and `jq` inspectability at the cost of horizontal scaling and multi-node persistence durability.

## Local Maven Commands

```bash
mvn test
mvn -B test
mvn -B clean test
```

## How to Run End-to-End

### 1. Build & Run Tests
```bash
mvn -B clean test
```

### 2. Run Orchestration Scenarios (`OrchestratorRunner`)
Each run executes the DAG workflow, invokes live `UrlShortenerService` operations during `CODE_GENERATION`, `TEST_VERIFICATION`, and `SECURITY_POLICY_CHECK`, and persists `run-state.json` and `audit-trail.jsonl` under `data/runs/<runId>/`.
```bash
# Greenfield happy path
java -cp "$(mvn -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout):target/classes" \
  com.orchestrator.app.OrchestratorRunner --scenario GREENFIELD --data-dir data/runs

# Brownfield scenario
java -cp "$(mvn -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout):target/classes" \
  com.orchestrator.app.OrchestratorRunner --scenario BROWNFIELD --data-dir data/runs

# Ambiguous scenario with rejected gates (triggers SAFE_STOPPED)
java -cp "$(mvn -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout):target/classes" \
  com.orchestrator.app.OrchestratorRunner --scenario AMBIGUOUS --reject-gates --data-dir data/runs

# Failure injection example (triggers bounded retries and rollback)
java -cp "$(mvn -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout):target/classes" \
  com.orchestrator.app.OrchestratorRunner --scenario GREENFIELD --fail-node test-shortener --data-dir data/runs
```

### 3. Run the Web Dashboard (`DashboardServer` via Docker Compose)
```bash
# Build and start the dashboard service on http://localhost:8080
docker compose up -d --build --force-recreate dashboard

# Verify DashboardServer startup logs
docker compose logs --tail=20 dashboard

# Stop containers when finished
docker compose down
```

### 4. Inspect Generated Artifacts
```bash
ls -la data/runs/
cat data/runs/<runId>/run-state.json
cat data/runs/<runId>/audit-trail.jsonl
```

In `run-state.json`, check the reliability metrics (`successRate`, `totalRetries`, `totalRollbacks`, `mttrMillis`, `endToEndLatencyMillis`, `policyViolationsBlocked`) and the `UrlShortenerService` outputs recorded in node artifacts (`sampleShortCode`, `resolvedUrl`, `totalClicks`, `blockedUnsafeScheme`).