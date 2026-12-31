package com.orchestrator.app;

import com.orchestrator.domain.AuditEvent;
import com.orchestrator.domain.GateDecision;
import com.orchestrator.domain.NodeType;
import com.orchestrator.domain.ReliabilityMetrics;
import com.orchestrator.domain.ScenarioType;
import com.orchestrator.domain.WorkflowNode;
import com.orchestrator.domain.WorkflowStatus;
import com.orchestrator.engine.OrchestrationEngine;
import com.orchestrator.engine.ScenarioGraphFactory;
import com.orchestrator.engine.WorkflowGraph;
import com.orchestrator.engine.WorkflowRun;
import com.orchestrator.execution.ExecutionOutcome;
import com.orchestrator.execution.NodeExecutor;
import com.orchestrator.execution.SimulatedSdlcExecutor;
import com.orchestrator.persistence.WorkflowPersistenceStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * CLI entry point that executes a DAG-based SDLC workflow for the URL Shortener domain,
 * runs independent ready nodes in parallel, wires context/re-planning/fallback paths,
 * records audit lineage, and prints reliability metrics.
 */
public final class OrchestratorRunner {

    public enum GateMode {
        PAUSE,
        APPROVE,
        REJECT
    }

    private static final Logger log = LoggerFactory.getLogger(OrchestratorRunner.class);
    private static final int MAX_STEPS = 100;

    private final ScenarioGraphFactory graphFactory;
    private final OrchestrationEngine engine;
    private final WorkflowPersistenceStore persistenceStore;
    private final Clock clock;
    private final ExecutorService workerPool;
    private final Set<String> ambiguousReplannedRuns = new HashSet<>();

    public OrchestratorRunner(
            ScenarioGraphFactory graphFactory,
            OrchestrationEngine engine,
            WorkflowPersistenceStore persistenceStore,
            Clock clock
    ) {
        this.graphFactory = graphFactory;
        this.engine = engine;
        this.persistenceStore = persistenceStore;
        this.clock = clock;
        this.workerPool = Executors.newFixedThreadPool(4);
    }

    public static void main(String[] args) {
        RunnerConfig config = RunnerConfig.parse(args);
        OrchestratorRunner runner = new OrchestratorRunner(
                new ScenarioGraphFactory(),
                new OrchestrationEngine(),
                new WorkflowPersistenceStore(config.dataDir()),
                Clock.systemUTC()
        );

        NodeExecutor executor = new SimulatedSdlcExecutor(config.retryOnceNodes(), config.alwaysFailNodes());
        try {
            WorkflowRun finalRun = runner.runScenario(config.scenario(), executor, config.gateMode(), config.reviewer());
            printSummary(finalRun, config.dataDir().resolve(finalRun.runId()));
        } finally {
            runner.shutdown();
        }
    }

    public void shutdown() {
        workerPool.shutdown();
    }

    /**
     * Backward-compatible overload for explicit approve/reject automated runs and tests.
     */
    public WorkflowRun runScenario(
            ScenarioType scenario,
            NodeExecutor executor,
            boolean approveGates,
            String reviewer
    ) {
        return runScenario(scenario, executor, approveGates ? GateMode.APPROVE : GateMode.REJECT, reviewer);
    }

    public WorkflowRun runScenario(
            ScenarioType scenario,
            NodeExecutor executor,
            GateMode gateMode,
            String reviewer
    ) {
        String runId = scenario.name().toLowerCase(Locale.ROOT) + "-" + UUID.randomUUID().toString().substring(0, 8);
        String workflowId = "wf-url-shortener-" + scenario.name().toLowerCase(Locale.ROOT);

        WorkflowGraph graph = graphFactory.build(scenario, workflowId);
        Instant startInstant = clock.instant();
        WorkflowRun run = engine.start(WorkflowRun.create(runId, graph, startInstant), startInstant);

        return executeLoop(run, executor, gateMode, reviewer, 0);
    }

    /**
     * Resumes a previously paused run (for example, after a human gate decision is recorded via the dashboard API).
     */
    public WorkflowRun resumeRun(
            WorkflowRun existingRun,
            NodeExecutor executor,
            GateMode gateMode,
            String reviewer
    ) {
        int persistedEventIndex = existingRun.auditTrail().size();
        return executeLoop(existingRun, executor, gateMode, reviewer, persistedEventIndex);
    }

    private WorkflowRun executeLoop(
            WorkflowRun initialRun,
            NodeExecutor executor,
            GateMode gateMode,
            String reviewer,
            int persistedEventIndex
    ) {
        WorkflowRun run = initialRun;
        ScenarioType scenario = run.graph().scenarioType();
        int steps = 0;

        while (!run.status().isTerminal() && run.status() != WorkflowStatus.WAITING_FOR_HUMAN && steps < MAX_STEPS) {
            steps++;
            Instant stepTime = clock.instant();

            List<WorkflowNode> ready = engine.readyNodes(run);
            if (ready.isEmpty()) {
                if (run.status() == WorkflowStatus.ROLLING_BACK) {
                    run = engine.enterReplanning(run, "Recovering DAG after rollback", stepTime);
                    run = persistProgress(run, persistedEventIndex);
                    persistedEventIndex = run.auditTrail().size();
                    continue;
                }
                if (run.status() == WorkflowStatus.REPLANNING) {
                    WorkflowRun resumed = new WorkflowRun(
                            run.runId(),
                            run.graph(),
                            WorkflowStatus.RUNNING,
                            run.startedAt(),
                            stepTime,
                            run.nodeStates(),
                            run.gateDecisions(),
                            run.auditTrail(),
                            run.metrics()
                    );
                    run = engine.start(resumed, stepTime);
                    run = persistProgress(run, persistedEventIndex);
                    persistedEventIndex = run.auditTrail().size();
                    continue;
                }
                run = engine.safeStop(run, "No ready nodes available to advance workflow", stepTime);
                run = persistProgress(run, persistedEventIndex);
                persistedEventIndex = run.auditTrail().size();
                break;
            }

            List<WorkflowNode> gateNodes = new ArrayList<>();
            List<WorkflowNode> executableNodes = new ArrayList<>();
            for (WorkflowNode candidate : ready) {
                if (candidate.requiresHumanApproval() || candidate.type() == NodeType.HUMAN_GATE) {
                    gateNodes.add(candidate);
                } else {
                    executableNodes.add(candidate);
                }
            }

            if (!executableNodes.isEmpty()) {
                run = executeBatchInParallel(run, executableNodes, executor, scenario, clock.instant());
                run = persistProgress(run, persistedEventIndex);
                persistedEventIndex = run.auditTrail().size();

                // In AMBIGUOUS scenario, trigger explicit upstream re-planning once replan-ambiguity succeeds
                if (!run.status().isTerminal()
                        && scenario == ScenarioType.AMBIGUOUS
                        && !ambiguousReplannedRuns.contains(run.runId())
                        && run.graph().nodes().stream().anyMatch(n -> "replan-ambiguity".equals(n.id()))
                        && run.stateOf("replan-ambiguity").status().name().equals("SUCCEEDED")) {
                    ambiguousReplannedRuns.add(run.runId());
                    Map<String, String> clarifiedArtifacts = new LinkedHashMap<>(run.stateOf("replan-ambiguity").artifacts());
                    clarifiedArtifacts.put("defaultTtlSeconds", "86400");
                    clarifiedArtifacts.put("customAliasPolicy", "alphanumeric-hyphen-underscore-3-32");
                    run = engine.replanFromUpstreamChange(
                            run,
                            "replan-ambiguity",
                            clarifiedArtifacts,
                            "Clarified TTL, custom alias, and analytics defaults in ambiguous scenario",
                            clock.instant()
                    );
                    run = persistProgress(run, persistedEventIndex);
                    persistedEventIndex = run.auditTrail().size();
                }
            } else if (!gateNodes.isEmpty()) {
                WorkflowNode gateNode = gateNodes.getFirst();
                run = engine.beginNode(run, gateNode.id(), clock.instant());
                if (run.stateOf(gateNode.id()).status().name().equals("WAITING_APPROVAL")) {
                    if (gateMode == GateMode.PAUSE) {
                        log.info("Run '{}' paused at human gate '{}' (awaiting approve/reject via API or dashboard)",
                                run.runId(), gateNode.id());
                        run = persistProgress(run, persistedEventIndex);
                        return run;
                    }
                    boolean approve = gateMode == GateMode.APPROVE;
                    GateDecision decision = new GateDecision(
                            gateNode.id(),
                            reviewer,
                            approve,
                            approve
                                    ? "Verified policy and scope artifacts for " + gateNode.name()
                                    : "Rejected gate during automated run for " + gateNode.name(),
                            clock.instant()
                    );
                    run = engine.recordGateDecision(run, decision, clock.instant());
                }
                run = persistProgress(run, persistedEventIndex);
                persistedEventIndex = run.auditTrail().size();
            }
        }

        if (steps >= MAX_STEPS && !run.status().isTerminal() && run.status() != WorkflowStatus.WAITING_FOR_HUMAN) {
            run = engine.safeStop(run, "Reached max step guard (" + MAX_STEPS + ")", clock.instant());
            persistProgress(run, persistedEventIndex);
        }

        return run;
    }

    private WorkflowRun executeBatchInParallel(
            WorkflowRun startingRun,
            List<WorkflowNode> batch,
            NodeExecutor executor,
            ScenarioType scenario,
            Instant batchStart
    ) {
        WorkflowRun run = startingRun;
        List<WorkflowNode> startedNodes = new ArrayList<>();

        for (WorkflowNode node : batch) {
            if (run.status().isTerminal()) {
                break;
            }
            if (engine.readyNodes(run).stream().noneMatch(n -> n.id().equals(node.id()))) {
                continue;
            }
            run = engine.beginNode(run, node.id(), batchStart);
            if (run.stateOf(node.id()).status().name().equals("RUNNING")) {
                startedNodes.add(node);
            }
        }

        if (startedNodes.isEmpty()) {
            return run;
        }

        final WorkflowRun snapshotForWorkers = run;
        Map<String, Map<String, String>> contextByNode = new LinkedHashMap<>();
        for (WorkflowNode node : startedNodes) {
            contextByNode.put(node.id(), engine.collectUpstreamContext(snapshotForWorkers, node.id()));
        }

        List<Callable<NodeExecutionResult>> tasks = new ArrayList<>();
        for (WorkflowNode node : startedNodes) {
            tasks.add(() -> {
                ExecutionOutcome outcome = executor.execute(snapshotForWorkers, node, scenario);
                return new NodeExecutionResult(node, outcome, contextByNode.get(node.id()));
            });
        }

        List<NodeExecutionResult> results = new ArrayList<>();
        try {
            List<Future<NodeExecutionResult>> futures = workerPool.invokeAll(tasks);
            for (Future<NodeExecutionResult> future : futures) {
                results.add(future.get());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return engine.safeStop(run, "Interrupted during parallel node execution", clock.instant());
        } catch (ExecutionException e) {
            return engine.safeStop(run, "Parallel node execution failed: " + e.getMessage(), clock.instant());
        }

        for (NodeExecutionResult result : results) {
            if (run.status().isTerminal()) {
                break;
            }
            WorkflowNode node = result.node();
            Instant finishTime = clock.instant();

            switch (result.outcome()) {
                case ExecutionOutcome.Success success -> {
                    Map<String, String> enriched = new LinkedHashMap<>(success.artifacts());
                    if (!result.upstreamContext().isEmpty()) {
                        enriched.put("upstreamContextKeys", String.join(",", result.upstreamContext().keySet()));
                    }
                    run = engine.completeNode(run, node.id(), enriched, finishTime);
                }
                case ExecutionOutcome.Failure failure -> {
                    if (node.type() != NodeType.SECURITY_POLICY_CHECK && node.type() != NodeType.HUMAN_GATE
                            && run.stateOf(node.id()).attempt() >= node.maxRetries()) {
                        run = engine.applyFallback(
                                run,
                                node.id(),
                                "deterministic-safe-artifact-fallback",
                                Map.of("fallbackReason", failure.errorMessage(), "nodeType", node.type().name()),
                                finishTime
                        );
                    } else {
                        run = engine.failNode(run, node.id(), failure.errorMessage(), finishTime);
                    }
                }
            }
        }

        return run;
    }

    private record NodeExecutionResult(
            WorkflowNode node,
            ExecutionOutcome outcome,
            Map<String, String> upstreamContext
    ) {}

    private WorkflowRun persistProgress(WorkflowRun run, int fromEventIndex) {
        if (fromEventIndex < run.auditTrail().size()) {
            List<AuditEvent> newEvents = run.auditTrail().subList(fromEventIndex, run.auditTrail().size());
            persistenceStore.appendAuditEvents(run.runId(), newEvents);
        }
        persistenceStore.saveRunSnapshot(run);
        return run;
    }

    private static void printSummary(WorkflowRun run, Path runDir) {
        ReliabilityMetrics m = run.metrics();
        log.info("Run ID: {} | Scenario: {} | Final Status: {}", run.runId(), run.graph().scenarioType(), run.status());
        log.info("Metrics -> successRate={} retries={} rollbacks={} mttrMs={} latencyMs={} policyBlocked={}",
                String.format(Locale.ROOT, "%.2f", m.successRate()),
                m.totalRetries(),
                m.totalRollbacks(),
                m.mttrMillis(),
                m.endToEndLatencyMillis(),
                m.policyViolationsBlocked());
        log.info("Artifacts persisted under: {}", runDir.toAbsolutePath());
    }

    record RunnerConfig(
            ScenarioType scenario,
            Path dataDir,
            GateMode gateMode,
            String reviewer,
            Set<String> retryOnceNodes,
            Set<String> alwaysFailNodes
    ) {
        static RunnerConfig parse(String[] args) {
            ScenarioType scenario = ScenarioType.GREENFIELD;
            Path dataDir = Path.of("data/runs");
            GateMode gateMode = GateMode.PAUSE;
            String reviewer = "lead-architect";
            Set<String> retryOnce = new HashSet<>();
            Set<String> alwaysFail = new HashSet<>();

            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--scenario" -> {
                        if (i + 1 < args.length) {
                            scenario = ScenarioType.valueOf(args[++i].trim().toUpperCase(Locale.ROOT));
                        }
                    }
                    case "--data-dir" -> {
                        if (i + 1 < args.length) {
                            dataDir = Path.of(args[++i]);
                        }
                    }
                    case "--reject-gates" -> gateMode = GateMode.REJECT;
                    case "--approve-gates" -> gateMode = GateMode.APPROVE;
                    case "--pause-gates" -> gateMode = GateMode.PAUSE;
                    case "--reviewer" -> {
                        if (i + 1 < args.length) {
                            reviewer = args[++i];
                        }
                    }
                    case "--retry-once" -> {
                        if (i + 1 < args.length) {
                            retryOnce.add(args[++i]);
                        }
                    }
                    case "--fail-node" -> {
                        if (i + 1 < args.length) {
                            alwaysFail.add(args[++i]);
                        }
                    }
                    default -> {
                        // Ignore unknown flags for forward compatibility
                    }
                }
            }
            return new RunnerConfig(scenario, dataDir, gateMode, reviewer, retryOnce, alwaysFail);
        }
    }
}
