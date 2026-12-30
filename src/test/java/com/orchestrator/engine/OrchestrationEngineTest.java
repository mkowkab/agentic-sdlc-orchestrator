package com.orchestrator.engine;

import com.orchestrator.domain.GateDecision;
import com.orchestrator.domain.NodeStatus;
import com.orchestrator.domain.ScenarioType;
import com.orchestrator.domain.WorkflowNode;
import com.orchestrator.domain.WorkflowStatus;
import com.orchestrator.execution.SimulatedSdlcExecutor;
import com.orchestrator.app.OrchestratorRunner;
import com.orchestrator.persistence.WorkflowPersistenceStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrchestrationEngineTest {

    private final OrchestrationEngine engine = new OrchestrationEngine();
    private final ScenarioGraphFactory graphFactory = new ScenarioGraphFactory();
    private final Instant baseTime = Instant.parse("2026-12-29T18:00:00Z");

    @Test
    void retriesTransientNodeFailureAndCompletesWorkflow() {
        WorkflowGraph graph = graphFactory.build(ScenarioType.GREENFIELD, "wf-retry");
        WorkflowRun run = engine.start(WorkflowRun.create("run-retry-1", graph, baseTime), baseTime);

        // Complete spec and arch
        run = advanceSingleNode(run, "spec-shortener", baseTime.plusSeconds(1));
        run = advanceSingleNode(run, "arch-shortener", baseTime.plusSeconds(2));

        // Start codegen-shortener, fail once (maxRetries = 2), then succeed on retry
        run = engine.beginNode(run, "codegen-shortener", baseTime.plusSeconds(3));
        assertEquals(NodeStatus.RUNNING, run.stateOf("codegen-shortener").status());

        run = engine.failNode(run, "codegen-shortener", "Transient build timeout", baseTime.plusSeconds(4));
        assertEquals(1, run.metrics().totalRetries());
        assertEquals(NodeStatus.READY, run.stateOf("codegen-shortener").status());
        assertEquals(1, run.stateOf("codegen-shortener").attempt());

        run = engine.beginNode(run, "codegen-shortener", baseTime.plusSeconds(5));
        run = engine.completeNode(run, "codegen-shortener", Map.of("module", "shortener-core"), baseTime.plusSeconds(6));
        assertEquals(NodeStatus.SUCCEEDED, run.stateOf("codegen-shortener").status());
    }

    @Test
    void rollsBackDownstreamNodesWhenRollbackTargetIsConfigured() {
        WorkflowGraph graph = graphFactory.build(ScenarioType.GREENFIELD, "wf-rollback");
        WorkflowRun run = engine.start(WorkflowRun.create("run-rb-1", graph, baseTime), baseTime);

        run = advanceSingleNode(run, "spec-shortener", baseTime.plusSeconds(1));
        run = advanceSingleNode(run, "arch-shortener", baseTime.plusSeconds(2));
        run = advanceSingleNode(run, "codegen-shortener", baseTime.plusSeconds(3));

        // test-shortener has maxRetries=2 and rollbackTargetNodeId="codegen-shortener"
        run = engine.beginNode(run, "test-shortener", baseTime.plusSeconds(4));
        run = engine.failNode(run, "test-shortener", "Attempt 1 fail", baseTime.plusSeconds(5));
        run = engine.beginNode(run, "test-shortener", baseTime.plusSeconds(6));
        run = engine.failNode(run, "test-shortener", "Attempt 2 fail", baseTime.plusSeconds(7));
        run = engine.beginNode(run, "test-shortener", baseTime.plusSeconds(8));
        run = engine.failNode(run, "test-shortener", "Attempt 3 final fail", baseTime.plusSeconds(9));

        assertEquals(WorkflowStatus.ROLLING_BACK, run.status());
        assertEquals(1, run.metrics().totalRollbacks());
        assertEquals(NodeStatus.READY, run.stateOf("codegen-shortener").status());
        assertEquals(NodeStatus.ROLLED_BACK, run.stateOf("test-shortener").status());
    }

    @Test
    void pausesAtHumanGateUntilApprovedOrHaltsWhenRejected() {
        WorkflowGraph graph = graphFactory.build(ScenarioType.AMBIGUOUS, "wf-gate");
        WorkflowRun run = engine.start(WorkflowRun.create("run-gate-1", graph, baseTime), baseTime);

        run = advanceSingleNode(run, "replan-ambiguity", baseTime.plusSeconds(1));

        // Next ready node is scope-clarification-gate (HUMAN_GATE)
        List<WorkflowNode> ready = engine.readyNodes(run);
        assertEquals(1, ready.size());
        assertEquals("scope-clarification-gate", ready.getFirst().id());

        run = engine.beginNode(run, "scope-clarification-gate", baseTime.plusSeconds(2));
        assertEquals(NodeStatus.WAITING_APPROVAL, run.stateOf("scope-clarification-gate").status());
        assertEquals(WorkflowStatus.WAITING_FOR_HUMAN, run.status());

        GateDecision rejection = new GateDecision(
                "scope-clarification-gate",
                "product-lead",
                false,
                "Custom alias TTL semantics still ambiguous",
                baseTime.plusSeconds(3)
        );
        run = engine.recordGateDecision(run, rejection, baseTime.plusSeconds(3));

        assertEquals(WorkflowStatus.SAFE_STOPPED, run.status());
        assertTrue(run.status().isTerminal());
        assertEquals(1, run.metrics().policyViolationsBlocked());
    }

    @Test
    void executesAllThreeScenarioGraphsEndToEnd(@TempDir Path tempDir) {
        Clock fixedClock = Clock.fixed(baseTime, ZoneOffset.UTC);
        OrchestratorRunner runner = new OrchestratorRunner(
                graphFactory,
                engine,
                new WorkflowPersistenceStore(tempDir),
                fixedClock
        );
        SimulatedSdlcExecutor executor = new SimulatedSdlcExecutor(Set.of("codegen-shortener"), Set.of());

        for (ScenarioType scenario : ScenarioType.values()) {
            WorkflowRun result = runner.runScenario(scenario, executor, true, "architect-reviewer");
            assertEquals(WorkflowStatus.COMPLETED, result.status(), "Scenario failed: " + scenario);
            assertEquals(1.0, result.metrics().successRate(), 0.0001);
            assertFalse(result.auditTrail().isEmpty());
        }
    }

    @Test
    void replanFromUpstreamChangeInvalidatesDownstreamAndRefreshesReady() {
        ScenarioGraphFactory factory = new ScenarioGraphFactory();
        WorkflowGraph graph = factory.build(ScenarioType.GREENFIELD, "wf-replan");
        OrchestrationEngine engine = new OrchestrationEngine();
        Instant t0 = Instant.parse("2026-12-30T00:00:00Z");

        WorkflowRun run = engine.start(WorkflowRun.create("run-replan", graph, t0), t0);
        run = engine.beginNode(run, "spec-shortener", t0.plusSeconds(1));
        run = engine.completeNode(run, "spec-shortener", Map.of("shortCodeAlphabet", "base62-7chars"), t0.plusSeconds(2));
        run = engine.beginNode(run, "arch-shortener", t0.plusSeconds(3));
        run = engine.completeNode(run, "arch-shortener", Map.of("storage", "redis"), t0.plusSeconds(4));

        // Upstream spec changes -> arch-shortener must be invalidated and spec re-arms downstream
        run = engine.replanFromUpstreamChange(
                run,
                "spec-shortener",
                Map.of("shortCodeAlphabet", "base62-8chars"),
                "Increased collision headroom requirement",
                t0.plusSeconds(5)
        );

        assertEquals(NodeStatus.SUCCEEDED, run.stateOf("spec-shortener").status());
        assertEquals(NodeStatus.READY, run.stateOf("arch-shortener").status());
        assertTrue(run.auditTrail().stream().anyMatch(e -> e.eventType().equals("REPLAN_APPLIED")));
    }

    @Test
    void applyFallbackMarksNodeSucceededWithFallbackMetadataAndUnblocksDownstream() {
        ScenarioGraphFactory factory = new ScenarioGraphFactory();
        WorkflowGraph graph = factory.build(ScenarioType.GREENFIELD, "wf-fallback");
        OrchestrationEngine engine = new OrchestrationEngine();
        Instant t0 = Instant.parse("2026-12-30T00:00:00Z");

        WorkflowRun run = engine.start(WorkflowRun.create("run-fallback", graph, t0), t0);
        run = engine.beginNode(run, "spec-shortener", t0.plusSeconds(1));
        run = engine.applyFallback(
                run,
                "spec-shortener",
                "default-base62-template",
                Map.of("specDoc", "docs/fallback-spec.md"),
                t0.plusSeconds(2)
        );

        assertEquals(NodeStatus.SUCCEEDED, run.stateOf("spec-shortener").status());
        assertEquals("FALLBACK", run.stateOf("spec-shortener").artifacts().get("executionMode"));
        assertEquals(NodeStatus.READY, run.stateOf("arch-shortener").status());
        assertTrue(run.auditTrail().stream().anyMatch(e -> e.eventType().equals("NODE_FALLBACK_APPLIED")));
    }

    @Test
    void collectUpstreamContextPreservesLineageFromSucceededDependencies() {
        ScenarioGraphFactory factory = new ScenarioGraphFactory();
        WorkflowGraph graph = factory.build(ScenarioType.GREENFIELD, "wf-lineage");
        OrchestrationEngine engine = new OrchestrationEngine();
        Instant t0 = Instant.parse("2026-12-30T00:00:00Z");

        WorkflowRun run = engine.start(WorkflowRun.create("run-lineage", graph, t0), t0);
        run = engine.beginNode(run, "spec-shortener", t0.plusSeconds(1));
        run = engine.completeNode(run, "spec-shortener", Map.of("shortCodeAlphabet", "base62-7chars"), t0.plusSeconds(2));

        Map<String, String> context = engine.collectUpstreamContext(run, "arch-shortener");
        assertEquals("base62-7chars", context.get("spec-shortener.shortCodeAlphabet"));
    }

    @Test
    void enforcePolicyGuardrailsBlocksViolationAndSafeStopsWorkflow() {
        ScenarioGraphFactory factory = new ScenarioGraphFactory();
        WorkflowGraph graph = factory.build(ScenarioType.GREENFIELD, "wf-policy");
        OrchestrationEngine engine = new OrchestrationEngine();
        Instant t0 = Instant.parse("2026-12-30T00:00:00Z");

        WorkflowRun run = engine.start(WorkflowRun.create("run-policy", graph, t0), t0);
        run = engine.enforcePolicyGuardrails(
                run,
                "sec-policy-check",
                Map.of("policyScan", "FAILED", "openRedirectGuard", "DISABLED"),
                t0.plusSeconds(1)
        );

        assertEquals(WorkflowStatus.SAFE_STOPPED, run.status());
        assertEquals(2, run.metrics().policyViolationsBlocked());
        assertTrue(run.auditTrail().stream().anyMatch(e -> e.eventType().equals("POLICY_GUARDRAIL_BLOCKED")));
    }

    private WorkflowRun advanceSingleNode(WorkflowRun run, String nodeId, Instant at) {
        WorkflowRun started = engine.beginNode(run, nodeId, at);
        return engine.completeNode(started, nodeId, Map.of("step", nodeId), at);
    }
}
