package com.orchestrator.execution;

import com.orchestrator.domain.NodeExecutionState;
import com.orchestrator.domain.ScenarioType;
import com.orchestrator.domain.WorkflowNode;
import com.orchestrator.engine.WorkflowRun;
import com.orchestrator.shortener.UrlShortenerService;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * SDLC step executor for the URL Shortener reference domain,
 * supporting simulated transient retries, fault injection, and live
 * UrlShortenerService execution per workflow run.
 */
public final class SimulatedSdlcExecutor implements NodeExecutor {

    private static final String SAMPLE_LONG_URL = "https://example.com/docs/agentic-sdlc";

    private final Set<String> failOnceOnFirstAttemptNodes;
    private final Set<String> alwaysFailNodes;
    private final UrlShortenerService sharedShortener;
    private final Map<String, UrlShortenerService> runShorteners = new ConcurrentHashMap<>();
    private final Map<String, String> createdCodesByRun = new ConcurrentHashMap<>();

    public SimulatedSdlcExecutor() {
        this(Set.of(), Set.of(), null);
    }

    public SimulatedSdlcExecutor(Set<String> failOnceOnFirstAttemptNodes, Set<String> alwaysFailNodes) {
        this(failOnceOnFirstAttemptNodes, alwaysFailNodes, null);
    }

    public SimulatedSdlcExecutor(
            Set<String> failOnceOnFirstAttemptNodes,
            Set<String> alwaysFailNodes,
            UrlShortenerService sharedShortener
    ) {
        this.failOnceOnFirstAttemptNodes = failOnceOnFirstAttemptNodes == null
                ? Set.of() : Set.copyOf(failOnceOnFirstAttemptNodes);
        this.alwaysFailNodes = alwaysFailNodes == null
                ? Set.of() : Set.copyOf(alwaysFailNodes);
        this.sharedShortener = sharedShortener;
    }

    private UrlShortenerService shortenerFor(String runId) {
        if (sharedShortener != null) {
            return sharedShortener;
        }
        return runShorteners.computeIfAbsent(runId, ignored -> new UrlShortenerService());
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

        UrlShortenerService shortener = shortenerFor(run.runId());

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
                var link = shortener.shorten(SAMPLE_LONG_URL, null, Instant.now().plusSeconds(3600));
                createdCodesByRun.put(run.runId(), link.code());
                artifacts.put("sampleShortCode", link.code());
                artifacts.put("sampleTargetUrl", link.longUrl());
            }
            case TEST_VERIFICATION -> {
                artifacts.put("testReport", "target/surefire-reports/shortener-suite.xml");
                artifacts.put("collisionRate", "0.0");
                String code = createdCodesByRun.computeIfAbsent(
                        run.runId(),
                        id -> shortener.shorten(SAMPLE_LONG_URL, null, null).code()
                );
                String resolved = shortener.resolveRedirect(code, "visitor-1", "https://example.org");
                var stats = shortener.analytics(code);
                artifacts.put("verifiedCode", code);
                artifacts.put("resolvedUrl", resolved);
                artifacts.put("totalClicks", String.valueOf(stats.totalClicks()));
            }
            case SECURITY_POLICY_CHECK -> {
                artifacts.put("policyScan", "PASSED");
                artifacts.put("openRedirectGuard", "ENABLED");
                artifacts.put("rateLimitRule", "100-req-per-min");
                boolean blockedUnsafeScheme = false;
                try {
                    shortener.shorten("javascript:alert(1)", null, null);
                } catch (IllegalArgumentException expected) {
                    blockedUnsafeScheme = true;
                }
                artifacts.put("blockedUnsafeScheme", String.valueOf(blockedUnsafeScheme));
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
