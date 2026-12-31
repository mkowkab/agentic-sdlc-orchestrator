# Agentic SDLC Orchestration System (`agentic-sdlc-orchestrator`)

A DAG-driven SDLC workflow orchestration engine built with **Java 26**, **Maven**, **Jackson**, and **JUnit 5**, paired with a zero-dependency web dashboard (`com.sun.net.httpserver.HttpServer`) and a companion Spring Boot + PostgreSQL + Spring Batch shortener module under `shortener-spring/`.

## Architecture Overview

- **DAG State Machine & Execution Engine (`OrchestrationEngine`)**: Validates workflow graphs (cycle detection and topological ordering) and tracks retries, capped rollbacks (`ROLLED_BACK` nodes returning to `PENDING`), policy guardrails, upstream context collection, fallback handling, and re-planning.
- **CLI & Parallel Runner (`OrchestratorRunner`)**: Executes independent ready DAG nodes concurrently via an executor pool, supports `--approve-gates`, `--reject-gates`, and `--pause-gates` (pausing runs in `WAITING_FOR_HUMAN` until decided via API/dashboard), triggers re-planning in `AMBIGUOUS` runs, and persists state and audit logs.
- **Web Dashboard (`DashboardServer` & `dashboard.html`)**: Serves `dashboard.html` over JDK's `HttpServer` and exposes endpoints for listing/triggering runs, inspecting state/audit streams, and handling human gates.
- **Agentic Execution Path (`AgenticSdlcExecutor` & `LlmAgentClient`)**: Generates specification markdown, writes generated Java source code, and compiles/runs verification checks via `javac`/`java`, using live LLM HTTP calls when an API key is configured and falling back to recorded responses without a key.
- **URL Shortener & Spring Boot Module**:
  - Core Java 26 shortener (`UrlShortenerService` & `ShortenerHttpServer`) with URL/SSRF checks, atomic alias reservation (`putIfAbsent`), expiry handling, rate limiting, and click analytics.
  - `shortener-spring/` module with Spring Boot, Spring Data JPA (PostgreSQL), REST/redirect endpoints, and a Spring Batch job (`expireLinksJob`) for flagging expired links.
- **Persistence & Observability (`WorkflowPersistenceStore`)**: Writes state snapshots (`run-state.json`) and append-only audit streams (`audit-trail.jsonl`) under `data/runs/<runId>/`.

## Scenarios

- **`GREENFIELD`**: Runs specification, architecture, code generation, test verification, security policy check, human release gate, and deployment.
- **`BROWNFIELD`**: Audits legacy short-link behavior, designs backward-compatible changes, builds an adapter, runs `test-regression` and `sec-audit` after `codegen-adapter`, and gates on `sec-compat-gate` before canary deployment.
- **`AMBIGUOUS`**: Starts with `replan-ambiguity`, triggers upstream re-planning to clarify TTL, alias, and analytics assumptions, pauses/evaluates `scope-clarification-gate`, and proceeds through clarified spec, code, test, and deployment.

## CLI & Dashboard Endpoints

- **Runner CLI (`OrchestratorRunner`)**: Supports `--scenario <GREENFIELD|BROWNFIELD|AMBIGUOUS>`, `--data-dir <path>`, `--pause-gates` (default), `--approve-gates`, `--reject-gates`, `--reviewer <name>`, `--retry-once <nodeId>`, and `--fail-node <nodeId>`.
- **Dashboard Server (`DashboardServer`)**: Accepts `--data-dir <path>` (default `data/runs`) and `--port <port>` (default `8080`), serving:
  - `GET /` — Dashboard UI (`dashboard.html`)
  - `GET /api/runs` & `POST /api/runs?scenario=...&rejectGates=...&failNode=...` — List or trigger runs
  - `GET /api/run/{runId}` & `GET /api/run/{runId}/audit` — Inspect `run-state.json` and `audit-trail.jsonl`
  - `POST /api/run/{runId}/gate` — Submit `{"nodeId","reviewer","approved","reason"}` for a waiting gate

## Limitations (What Is Simulated)

- **Simulated SDLC Stage Execution (`SimulatedSdlcExecutor`)**: Default SDLC stage outputs, transient retries, and fault/failure injections (`--retry-once`, `--fail-node`) are simulated in code rather than invoking real external CI/CD runners, cloud deployments, or production infrastructure.
- **Simulated / Harness Verification in `AgenticSdlcExecutor`**: While `AgenticSdlcExecutor` writes files to disk and compiles/executes a generated verifier harness via `javac` and `java` (using recorded responses when no LLM API key is set), it does not deploy to or run end-to-end tests against a live external environment.
- **Linearized DAG View in Dashboard**: `dashboard.html` topologically orders nodes and connects them with `->` arrows rather than rendering branching/fan-out dependency edges in a full graph layout.
- **Gate Rejection State Transition**: Rejecting a paused human gate transitions the run out of `WAITING_FOR_HUMAN` (typically to `SAFE_STOPPED` or a terminal status); reversing a rejection requires starting a new run rather than re-approving the same rejected run.
- **In-Memory State in `UrlShortenerService`**: The core Java 26 `UrlShortenerService` stores short links, rate-limit windows, and click analytics in in-memory concurrent maps rather than a persistent database.
- **Standalone `shortener-spring/` Module**: The Spring Boot + PostgreSQL + Spring Batch implementation lives in `shortener-spring/` and requires a running PostgreSQL instance for persistence and batch execution.

## Build & Run

```bash
# Run core Java 26 tests
mvn -B clean test

# Package JAR
mvn -B clean package

# Start stack / dashboard
docker compose up -d --build --force-recreate dashboard

# Run Spring Boot module (with PostgreSQL running)
mvn -B -f shortener-spring/pom.xml test
```