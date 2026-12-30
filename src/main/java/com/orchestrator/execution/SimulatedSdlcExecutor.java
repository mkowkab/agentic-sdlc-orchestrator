package com.orchestrator.execution;

import com.orchestrator.domain.NodeExecutionState;
import com.orchestrator.domain.ScenarioType;
import com.orchestrator.domain.WorkflowNode;
import com.orchestrator.engine.WorkflowRun;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Deterministic SDLC step simulator for the URL Shortener reference domain,
 * supporting simulated transient retries and targeted fault injection.
 */
public final class SimulatedSdlcExecutor implements NodeExecutor {

    private final Set<String> failOnceOnFirstAttemptNodes;
    private final Set<String> alwaysFailNodes;

    public SimulatedSdlcExecutor() {
        this(Set.of(), Set.of());
    }

    public SimulatedSdlcExecutor(Set<String> failOnceOnFirstAttemptNodes, Set<String> alwaysFailNodes) {
        this.failOnceOnFirstAttemptNodes = failOnceOnFirstAttemptNodes == null
                ? Set.of() : Set.copyOf(failOnceOnFirstAttemptNodes);
        this.alwaysFailNodes = alwaysFailNodes == null
                ? Set.of() : Set.copyOf(alwaysFailNodes);
    }

    @Override
    public ExecutionOutcome execute(WorkflowRun run, WorkflowNode node, ScenarioType scenario) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(node, "node must not be null");
        Objects.requireNonNull(scenario, "scenario must not be null");

        NodeExecutionState state = run.stateOf(node.id());
        int currentAttemptNumber = state.attempt() + 1;

        if (alwaysFailNodes.contains(node.id())) {
            return new ExecutionOutcome.Failure(
                    "Injected deterministic failure on node '" + node.id() + "' (attempt " + currentAttemptNumber + ")"
            );
        }

        if (failOnceOnFirstAttemptNodes.contains(node.id()) && currentAttemptNumber == 1) {
            return new ExecutionOutcome.Failure(
                    "Simulated transient timeout/collision on node '" + node.id() + "' during first attempt"
            );
        }

        Map<String, String> artifacts = new LinkedHashMap<>();
        artifacts.put("scenario", scenario.name());
        artifacts.put("nodeType", node.type().name());
        artifacts.put("attempt", String.valueOf(currentAttemptNumber));

        switch (node.type()) {
            case SPECIFICATION -> {
                artifacts.put("specDoc", "docs/shortener-" + scenario.name().toLowerCase() + "-spec.md");
                artifacts.put("shortCodeAlphabet", "base62-7chars");
            }
            case ARCHITECTURE -> {
                artifacts.put("adrDoc", "docs/adr-url-shortener-kv-cache.md");
                artifacts.put("readPathTargetP99Ms", "15");
            }
            case CODE_GENERATION -> {
                artifacts.put("serviceModule", "url-shortener-core");
                artifacts.put("endpoints", "POST /api/v1/links, GET /{code}");
            }
            case TEST_VERIFICATION -> {
                artifacts.put("testReport", "target/surefire-reports/shortener-suite.xml");
                artifacts.put("collisionRate", "0.0");
            }
            case SECURITY_POLICY_CHECK -> {
                artifacts.put("policyScan", "PASSED");
                artifacts.put("openRedirectGuard", "ENABLED");
                artifacts.put("rateLimitRule", "100-req-per-min");
            }
            case DEPLOYMENT -> {
                artifacts.put("deploymentTarget", scenario == ScenarioType.BROWNFIELD ? "canary-10pct" : "staging-cluster");
                artifacts.put("healthStatus", "HEALTHY");
            }
            case REPLAN_ANALYSIS -> {
                artifacts.put("openQuestions", "ttl-default,custom-alias-collision,click-telemetry-granularity");
                artifacts.put("replanStatus", "CLARIFIED");
            }
            case HUMAN_GATE, ROLLBACK_ACTION -> {
                artifacts.put("checkpoint", node.id());
            }
        }

        return new ExecutionOutcome.Success(artifacts);
    }
}
