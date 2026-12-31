# Agentic SDLC Orchestrator

An orchestration engine that takes a software requirement through specification, design, code, tests, security checks, human approval, and release. Work runs as a dependency graph with retries, rollback, policy checks, and a full audit trail.

The target application is a URL shortener. The guiding rule: **agents propose, deterministic code decides, and humans approve releases.**

**Stack:** Java 26, Maven, Jackson, JUnit 5, Docker. The companion module in `shortener-spring/` uses Spring Boot, PostgreSQL, and Spring Batch.

## Quick start

No API key is needed. Without one, the agent uses recorded responses.

```bash
docker compose up -d --build dashboard
```

Open http://localhost:8080, pick a scenario, and select **Trigger New Run**. The run pauses at a human gate. Approve it to continue.

```bash
docker compose down    # when finished
```

To use a live model, set one key before starting. If both are set, Gemini is used.

```bash
export GEMINI_API_KEY=...   # or OPENAI_API_KEY
```

## Architecture

```mermaid
flowchart LR
    CLI[CLI: OrchestratorRunner] --> Engine
    UI[Dashboard: DashboardServer] --> CLI
    Engine[OrchestrationEngine<br/>state, gates, retries, rollback] --> Graph[WorkflowGraph<br/>validated DAG]
    CLI --> Exec{Executor}
    Exec -->|agentic| Agent[AgenticSdlcExecutor]
    Exec -->|simulated| Sim[SimulatedSdlcExecutor]
    Agent --> LLM[LlmAgentClient<br/>live or recorded]
    Agent --> Proc[javac and java<br/>compile and run generated code]
    CLI --> Store[(run-state.json<br/>audit-trail.jsonl)]
```

| Component | Responsibility |
|---|---|
| `OrchestrationEngine` | State machine for runs and nodes: gates, retries, rollback, policy checks, re-planning, safe stop |
| `WorkflowGraph` | Validates the graph: rejects cycles, unknown dependencies, and unknown rollback targets |
| `ScenarioGraphFactory` | Defines the graph for each scenario |
| `OrchestratorRunner` | CLI and execution loop; runs independent ready nodes in parallel |
| `AgenticSdlcExecutor` | Generates a specification and Java code, then compiles and runs that code |
| `LlmAgentClient` | Calls Gemini or OpenAI, or returns a recorded response |
| `WorkflowPersistenceStore` | Saves run state and the append-only audit log |
| `DashboardServer` | Web UI and API for starting, inspecting, and approving runs |
| `UrlShortenerService`, `ShortenerHttpServer` | The URL shortener and its HTTP API |

### Control flow

1. A node becomes ready when all its dependencies have succeeded.
2. Ready nodes run in parallel. The next step waits for the whole batch to finish.
3. A node's output passes the policy guardrails before the node can succeed.
4. At a human gate, the run pauses and is saved to disk. It can be resumed by another process.
5. Failures follow this order:

| Step | What happens |
|---|---|
| Retry | The node runs again, up to its own limit (0 to 2 retries) |
| Fallback | Specification and architecture nodes only. Failed code, tests, or deployments can never continue this way |
| Rollback | Returns to an earlier node and re-runs everything after it, up to 3 times per run |
| Safe stop | The run ends without deploying. A failed security check or rejected gate stops the run directly |

A node with no rollback target that cannot use fallback ends the run as `FAILED`.

## Scenarios

| Scenario | Graph |
|---|---|
| `GREENFIELD` | spec → architecture → code → tests → security check → **release gate** → deploy |
| `BROWNFIELD` | audit existing service → design → adapter code → regression tests **in parallel with** security audit → **compatibility gate** → canary deploy |
| `AMBIGUOUS` | analyze ambiguity → re-plan with explicit TTL and alias assumptions → **scope gate** → spec → code → tests → deploy |

In `AMBIGUOUS`, a human accepts or rejects the stated assumptions before any code is generated.

### Run them from the command line

Requires JDK 26 and Maven 3.9 or later.

```bash
mvn -B clean package
export CP="target/classes:$(mvn -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout)"
alias orchestrate='java -cp "$CP" com.orchestrator.app.OrchestratorRunner'
```

| Command | Expected result |
|---|---|
| `orchestrate --scenario GREENFIELD` | `WAITING_FOR_HUMAN`; approve it in the dashboard |
| `orchestrate --scenario GREENFIELD --approve-gates` | `COMPLETED` |
| `orchestrate --scenario BROWNFIELD --approve-gates` | `COMPLETED` |
| `orchestrate --scenario AMBIGUOUS --approve-gates` | `COMPLETED`, with a re-plan in the audit log |
| `orchestrate --scenario AMBIGUOUS --reject-gates` | `SAFE_STOPPED`; no code is generated |
| `orchestrate --scenario GREENFIELD --approve-gates --retry-once codegen-shortener` | `COMPLETED` after 1 retry |
| `orchestrate --scenario GREENFIELD --approve-gates --fail-node test-shortener` | `SAFE_STOPPED` after 8 retries and 3 rollbacks; never deploys |
| `orchestrate --scenario BROWNFIELD --approve-gates --fail-node sec-audit` | `SAFE_STOPPED`; a failed security audit blocks release |

### CLI options

| Option | Purpose |
|---|---|
| `--scenario <name>` | `GREENFIELD` (default), `BROWNFIELD`, or `AMBIGUOUS` |
| `--executor <mode>` | `agentic` (default) or `simulated` |
| `--requirement "<text>"` | Requirement passed to the agent. It changes the output only with a live model |
| `--pause-gates` | Pause for a human decision (default) |
| `--approve-gates`, `--reject-gates` | Decide every gate automatically, for demos and CI |
| `--reviewer <name>` | Name recorded for automatic decisions |
| `--retry-once <nodeId>`, `--fail-node <nodeId>` | Inject a temporary or permanent failure |
| `--data-dir <path>` | Output folder (default `data/runs`) |

## Run output

Each run writes to `data/runs/<runId>/`:

| File | Contents |
|---|---|
| `run-state.json` | Graph, node states, artifacts, gate decisions, and metrics |
| `audit-trail.jsonl` | One line per event: starts, retries, rollbacks, policy checks, approvals |
| `agent-artifacts/` | Requirement, specification, generated source, and test report (agentic runs) |

Each generated artifact records `llmSource` as `live:gemini`, `live:openai`, or `recorded`.

| Metric | Meaning |
|---|---|
| `successRate` | Share of nodes that succeeded in this run |
| `totalRetries`, `totalRollbacks` | Counts for this run |
| `mttrMillis` | Approximate: time from run start to the latest rollback or stop, not true repair time |
| `endToEndLatencyMillis` | Run duration, including time spent waiting for approval |
| `policyViolationsBlocked` | Guardrail violations plus rejected gates |

## APIs

### Dashboard (port 8080)

| Endpoint | Purpose |
|---|---|
| `GET /api/runs` | List runs |
| `POST /api/runs?scenario=&executor=&requirement=&rejectGates=&failNode=` | Start a run |
| `GET /api/run/{runId}` | Run state |
| `GET /api/run/{runId}/audit` | Audit events |
| `POST /api/run/{runId}/gate` | Decide a gate: `{"nodeId", "reviewer", "approved", "reason"}` |

### URL shortener (port 8081)

```bash
java -cp "$CP" com.orchestrator.shortener.ShortenerHttpServer --port 8081

curl -X POST localhost:8081/api/v1/links \
  -H 'Content-Type: application/json' \
  -d '{"longUrl":"https://example.com/docs","customAlias":"docs"}'
curl -i localhost:8081/docs
curl localhost:8081/api/v1/links/docs/analytics
```

| Endpoint | Purpose | Status codes |
|---|---|---|
| `POST /api/v1/links` | Create a link. `customAlias` and `expiresAt` are optional | 201, 400 |
| `GET /{code}` | Redirect and record a click | 302, 404, 410 |
| `GET /api/v1/links/{code}` | Link details | 200, 400 |
| `GET /api/v1/links/{code}/analytics` | Clicks by day and referrer, and unique visitors | 200, 400 |
| `DELETE /api/v1/links/{code}` | Delete a link | 200, 404 |

`410` is returned for expired links and also when a visitor exceeds the rate limit.

## Testing

```bash
mvn -B clean test
```

| Area | What the tests cover |
|---|---|
| Graph | Cycle detection, ordering, invalid dependencies and rollback targets |
| Engine | Retries, rollback, gates, re-planning, fallback, policy blocking |
| Runner | Permanent failures never deploy, recovery after rollback, parallel nodes during rollback, approvals that survive a restart |
| Agent | Generated code compiles and runs, broken code never ships, hanging code is stopped, environment variables are hidden |
| Dashboard | Approval flow, resume after restart, path traversal, invalid input |
| Shortener | Aliases, expiry, analytics, blocked URLs, rate limits, HTTP API |

GitHub Actions runs the tests and builds the Docker image on every push. Automated tests use recorded model responses, so they are repeatable and need no key.

## Engineering summary

### Key decisions

| Decision | Why | Trade-off |
|---|---|---|
| Custom DAG engine instead of a workflow framework | Control flow is explicit and can be tested directly | Lacks the durability and tooling of a product such as Temporal |
| Exit codes and rules decide pass or fail, not the model | A model cannot approve its own work | Checks are only as good as the tests behind them |
| Fallback limited to documents | A failed test or deployment must never look like a success | More runs stop and need a person |
| Immutable run state | Each transition is easy to test and audit | Copies state on every change |
| Files instead of a database for run history | Nothing to install, and easy to inspect | Suits a single instance only |
| Recorded model responses | Anyone can run the full flow for free | Recorded output does not respond to a custom requirement |

### Risks and controls

| Risk | Control |
|---|---|
| Generated code is wrong | It is compiled and run before release; failures roll back |
| Generated code hangs or reads API keys | 30-second timeout and an empty environment |
| Unsafe release | Policy guardrails and a human gate |
| Endless retry loop | Limits on retries, rollbacks, and total steps |
| Links to internal addresses | Private, loopback, and link-local addresses are rejected, along with non-HTTP schemes |
| Two users claim the same alias | Aliases are reserved atomically |

### Assumptions

- One orchestrator instance runs at a time.
- The dashboard is used by trusted people on a local machine.
- The verification test checks the behavior the agent is asked to generate: URL validation and repeatable short codes.

### Limitations

- **Partly simulated:** Specification, code generation, and test verification are real in agentic mode. Architecture, security-scan, re-planning, and deployment outputs are simulated, and nothing is deployed.
- **Small generated scope:** The agent generates one class, `GeneratedShortCodeService`. It does not modify `UrlShortenerService`.
- **Brownfield does not analyze the codebase:** The impact analysis and adapter stages show the workflow, not real changes to existing code.
- **Fixed re-planning:** The ambiguous scenario applies predefined assumptions rather than ones worked out by a model.
- **Not a sandbox:** Generated code has the same file and network access as the orchestrator.
- **No authentication:** Reviewer names are not verified. Compose publishes the dashboard on localhost only.
- **Audit log is not tamper-proof:** It is append-only by convention, with no signing or hashing.
- **In-memory links:** The core shortener loses its data on restart.
- **Spring module is incomplete:** `shortener-spring/` is a work in progress. It has no tests, is not part of CI or Compose, and is not yet wired to start and run its batch job.

### Next steps

1. Complete the Spring module, with Testcontainers tests in CI.
2. Run generated code in an isolated container with no network access.
3. Add authentication, so that approvals are tied to a verified identity.
4. Let the agent change existing code on a branch and run the full test suite against it.
5. Move run state to PostgreSQL to support multiple instances.
