package com.orchestrator.app;

import com.orchestrator.domain.AuditEvent;
import com.orchestrator.domain.GateDecision;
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
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/**
 * CLI entry point that executes a DAG-based SDLC workflow for the URL Shortener domain,
 * records audit lineage, and prints reliability metrics.
 */
public final class OrchestratorRunner {

    private static final Logger log = LoggerFactory.getLogger(OrchestratorRunner.class);
    private static final int MAX_STEPS = 100;

    private final ScenarioGraphFactory graphFactory;
    private final OrchestrationEngine engine;
    private final WorkflowPersistenceStore persistenceStore;
    private final Clock clock;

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
        WorkflowRun finalRun = runner.runScenario(config.scenario(), executor, config.approveGates(), config.reviewer());

        printSummary(finalRun, config.dataDir().resolve(finalRun.runId()));
    }

    public WorkflowRun runScenario(
            ScenarioType scenario,
            NodeExecutor executor,
            boolean approveGates,
            String reviewer
    ) {
        String runId = scenario.name().toLowerCase(Locale.ROOT) + "-" + UUID.randomUUID().toString().substring(0, 8);
        String workflowId = "wf-url-shortener-" + scenario.name().toLowerCase(Locale.ROOT);

        WorkflowGraph graph = graphFactory.build(scenario, workflowId);
        Instant startInstant = clock.instant();
        WorkflowRun run = engine.start(WorkflowRun.create(runId, graph, startInstant), startInstant);

        int persistedEventIndex = 0;
        int steps = 0;

        while (!run.status().isTerminal() && steps < MAX_STEPS) {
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
                    // Re-evaluate ready nodes once re-planning transitions back to RUNNING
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

            WorkflowNode nextNode = ready.getFirst();
            run = engine.beginNode(run, nextNode.id(), stepTime);

            if (run.stateOf(nextNode.id()).status().name().equals("WAITING_APPROVAL")) {
                GateDecision decision = new GateDecision(
                        nextNode.id(),
                        reviewer,
                        approveGates,
                        approveGates
                                ? "Verified policy and scope artifacts for " + nextNode.name()
                                : "Rejected gate during simulated run for " + nextNode.name(),
                        clock.instant()
                );
                run = engine.recordGateDecision(run, decision, clock.instant());
            } else {
                ExecutionOutcome outcome = executor.execute(run, nextNode, scenario);
                Instant finishTime = clock.instant();
                switch (outcome) {
                    case ExecutionOutcome.Success success ->
                            run = engine.completeNode(run, nextNode.id(), success.artifacts(), finishTime);
                    case ExecutionOutcome.Failure failure ->
                            run = engine.failNode(run, nextNode.id(), failure.errorMessage(), finishTime);
                }
            }

            run = persistProgress(run, persistedEventIndex);
            persistedEventIndex = run.auditTrail().size();
        }

        if (steps >= MAX_STEPS && !run.status().isTerminal()) {
            run = engine.safeStop(run, "Reached max step guard (" + MAX_STEPS + ")", clock.instant());
            persistProgress(run, persistedEventIndex);
        }

        return run;
    }

    private WorkflowRun persistProgress(WorkflowRun run, int fromEventIndex) {
        List<AuditEvent> newEvents = run.auditTrail().subList(fromEventIndex, run.auditTrail().size());
        persistenceStore.appendAuditEvents(run.runId(), newEvents);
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
            boolean approveGates,
            String reviewer,
            Set<String> retryOnceNodes,
            Set<String> alwaysFailNodes
    ) {
        static RunnerConfig parse(String[] args) {
            ScenarioType scenario = ScenarioType.GREENFIELD;
            Path dataDir = Path.of("data/runs");
            boolean approveGates = true;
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
                    case "--reject-gates" -> approveGates = false;
                    case "--approve-gates" -> approveGates = true;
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
            return new RunnerConfig(scenario, dataDir, approveGates, reviewer, retryOnce, alwaysFail);
        }
    }
}
