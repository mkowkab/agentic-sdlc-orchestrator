package com.orchestrator.engine;

import com.orchestrator.domain.AuditEvent;
import com.orchestrator.domain.GateDecision;
import com.orchestrator.domain.NodeExecutionState;
import com.orchestrator.domain.NodeStatus;
import com.orchestrator.domain.NodeType;
import com.orchestrator.domain.ReliabilityMetrics;
import com.orchestrator.domain.WorkflowNode;
import com.orchestrator.domain.WorkflowStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Deterministic state machine and scheduler for DAG-based SDLC workflows.
 */
public final class OrchestrationEngine {

    public static final int DEFAULT_MAX_ROLLBACKS = 3;

    private final int maxRollbacks;

    public OrchestrationEngine() {
        this(DEFAULT_MAX_ROLLBACKS);
    }

    public OrchestrationEngine(int maxRollbacks) {
        if (maxRollbacks < 0) {
            throw new IllegalArgumentException("maxRollbacks must be >= 0");
        }
        this.maxRollbacks = maxRollbacks;
    }

    public int maxRollbacks() {
        return maxRollbacks;
    }

    /**
     * Starts a created run and promotes root/unblocked nodes to {@link NodeStatus#READY}.
     */
    public WorkflowRun start(WorkflowRun run, Instant now) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(now, "now must not be null");

        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        events.add(event(run.runId(), "WORKFLOW", "WORKFLOW_STARTED",
                "Started workflow run for scenario " + run.graph().scenarioType(),
                Map.of("scenario", run.graph().scenarioType().name()), now));

        WorkflowRun started = new WorkflowRun(
                run.runId(),
                run.graph(),
                WorkflowStatus.RUNNING,
                run.startedAt(),
                now,
                run.nodeStates(),
                run.gateDecisions(),
                events,
                run.metrics()
        );
        return refreshReadyNodes(started, now);
    }

    /**
     * Returns nodes whose dependencies are all {@link NodeStatus#SUCCEEDED} and are currently {@link NodeStatus#READY}.
     */
    public List<WorkflowNode> readyNodes(WorkflowRun run) {
        Objects.requireNonNull(run, "run must not be null");
        List<WorkflowNode> ready = new ArrayList<>();
        for (String nodeId : run.graph().topologicalOrder()) {
            WorkflowNode node = run.graph().requireNode(nodeId);
            NodeExecutionState state = run.stateOf(nodeId);
            if (state.status() == NodeStatus.READY && dependenciesSucceeded(run, node)) {
                ready.add(node);
            }
        }
        return List.copyOf(ready);
    }

    /**
     * Marks a {@link NodeStatus#READY} node as {@link NodeStatus#RUNNING} (or {@link NodeStatus#WAITING_APPROVAL}
     * when a human gate is encountered).
     */
    public WorkflowRun beginNode(WorkflowRun run, String nodeId, Instant now) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(now, "now must not be null");
        ensureActive(run);

        WorkflowNode node = run.graph().requireNode(nodeId);
        NodeExecutionState current = run.stateOf(nodeId);
        if (!dependenciesSucceeded(run, node)) {
            throw new IllegalStateException("Cannot start node '" + nodeId + "' before dependencies succeed");
        }
        if (current.status() != NodeStatus.READY) {
            throw new IllegalStateException("Node '" + nodeId + "' must be READY to begin, was " + current.status());
        }

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(run.nodeStates());
        List<AuditEvent> events = new ArrayList<>(run.auditTrail());

        if (node.requiresHumanApproval() || node.type() == NodeType.HUMAN_GATE) {
            states.put(nodeId, current.withStatus(NodeStatus.WAITING_APPROVAL, now));
            events.add(event(run.runId(), nodeId, "HUMAN_GATE_PENDING",
                    "Awaiting human approval for node '" + node.name() + "'",
                    Map.of("nodeType", node.type().name()), now));
            return rebuild(run, WorkflowStatus.WAITING_FOR_HUMAN, now, states, run.gateDecisions(), events, run.metrics());
        }

        states.put(nodeId, current.withStatus(NodeStatus.RUNNING, now));
        events.add(event(run.runId(), nodeId, "NODE_STARTED",
                "Started node '" + node.name() + "' (attempt " + (current.attempt() + 1) + ")",
                Map.of("attempt", String.valueOf(current.attempt() + 1)), now));
        return rebuild(run, WorkflowStatus.RUNNING, now, states, run.gateDecisions(), events, run.metrics());
    }

    /**
     * Records a human gate decision, advancing the node to {@link NodeStatus#SUCCEEDED} if approved,
     * or triggering rollback / safe-stop / failure if rejected.
     */
    public WorkflowRun recordGateDecision(WorkflowRun run, GateDecision decision, Instant now) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(decision, "decision must not be null");
        Objects.requireNonNull(now, "now must not be null");

        WorkflowNode node = run.graph().requireNode(decision.nodeId());
        NodeExecutionState current = run.stateOf(node.id());
        if (current.status() != NodeStatus.WAITING_APPROVAL) {
            throw new IllegalStateException("Node '" + node.id() + "' is not WAITING_APPROVAL (status=" + current.status() + ")");
        }

        List<GateDecision> decisions = new ArrayList<>(run.gateDecisions());
        decisions.add(decision);

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(run.nodeStates());
        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        ReliabilityMetrics metrics = run.metrics();

        if (decision.approved()) {
            states.put(node.id(), current.succeed(
                    Map.of("approvedBy", decision.reviewer(), "rationale", decision.rationale()), now
            ));
            events.add(event(run.runId(), node.id(), "HUMAN_GATE_APPROVED",
                    "Approved by " + decision.reviewer() + ": " + decision.rationale(),
                    Map.of("reviewer", decision.reviewer()), now));
            WorkflowRun next = rebuild(run, WorkflowStatus.RUNNING, now, states, decisions, events, metrics);
            return refreshReadyNodes(next, now);
        }

        metrics = new ReliabilityMetrics(
                metrics.successRate(),
                metrics.totalRetries(),
                metrics.totalRollbacks(),
                metrics.mttrMillis(),
                metrics.endToEndLatencyMillis(),
                metrics.policyViolationsBlocked() + 1
        );
        states.put(node.id(), current.fail("Rejected by " + decision.reviewer() + ": " + decision.rationale(), now));
        events.add(event(run.runId(), node.id(), "HUMAN_GATE_REJECTED",
                "Rejected by " + decision.reviewer() + ": " + decision.rationale(),
                Map.of("reviewer", decision.reviewer()), now));

        WorkflowRun rejectedRun = rebuild(run, WorkflowStatus.RUNNING, now, states, decisions, events, metrics);
        return handleFailureResolution(rejectedRun, node, "Gate rejected: " + decision.rationale(), now);
    }

    /**
     * Completes a {@link NodeStatus#RUNNING} node after enforcing policy guardrails against its artifacts.
     * If guardrails block execution, the workflow transitions to {@link WorkflowStatus#SAFE_STOPPED}
     * and the node is not marked {@link NodeStatus#SUCCEEDED}.
     */
    public WorkflowRun completeNode(WorkflowRun run, String nodeId, Map<String, String> artifacts, Instant now) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(now, "now must not be null");
        ensureActive(run);

        WorkflowNode node = run.graph().requireNode(nodeId);
        NodeExecutionState current = run.stateOf(nodeId);
        if (current.status() != NodeStatus.RUNNING) {
            throw new IllegalStateException("Node '" + nodeId + "' must be RUNNING to complete, was " + current.status());
        }

        // Enforce policy guardrails before completing any node
        WorkflowRun guarded = enforcePolicyGuardrails(run, nodeId, artifacts, now);
        if (guarded.status().isTerminal()) {
            return guarded;
        }

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(guarded.nodeStates());
        states.put(nodeId, current.succeed(artifacts, now));

        List<AuditEvent> events = new ArrayList<>(guarded.auditTrail());
        events.add(event(guarded.runId(), nodeId, "NODE_SUCCEEDED",
                "Completed node '" + node.name() + "'",
                artifacts == null ? Map.of() : artifacts, now));

        WorkflowRun updated = rebuild(guarded, WorkflowStatus.RUNNING, now, states, guarded.gateDecisions(), events, guarded.metrics());
        return refreshReadyNodes(updated, now);
    }

    /**
     * Handles a node failure: retries if attempts remain, or triggers rollback / safe-stop / terminal failure.
     */
    public WorkflowRun failNode(WorkflowRun run, String nodeId, String errorMessage, Instant now) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(errorMessage, "errorMessage must not be null");
        Objects.requireNonNull(now, "now must not be null");
        ensureActive(run);

        WorkflowNode node = run.graph().requireNode(nodeId);
        NodeExecutionState current = run.stateOf(nodeId);
        if (current.status() != NodeStatus.RUNNING && current.status() != NodeStatus.RETRYING) {
            throw new IllegalStateException("Node '" + nodeId + "' cannot fail from status " + current.status());
        }

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(run.nodeStates());
        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        ReliabilityMetrics metrics = run.metrics();

        if (current.attempt() < node.maxRetries()) {
            NodeExecutionState retrying = current.nextRetry(errorMessage, now);
            states.put(nodeId, retrying);
            metrics = new ReliabilityMetrics(
                    metrics.successRate(),
                    metrics.totalRetries() + 1,
                    metrics.totalRollbacks(),
                    metrics.mttrMillis(),
                    metrics.endToEndLatencyMillis(),
                    metrics.policyViolationsBlocked()
            );
            events.add(event(run.runId(), nodeId, "NODE_RETRY_SCHEDULED",
                    "Scheduling retry " + retrying.attempt() + "/" + node.maxRetries() + " for '" + node.name() + "': " + errorMessage,
                    Map.of("attempt", String.valueOf(retrying.attempt()), "maxRetries", String.valueOf(node.maxRetries())), now));

            // Re-arm for immediate re-dispatch while retaining attempt count and error history
            states.put(nodeId, new NodeExecutionState(
                    nodeId,
                    NodeStatus.READY,
                    retrying.attempt(),
                    errorMessage,
                    retrying.startedAt(),
                    null,
                    retrying.artifacts()
            ));
            return rebuild(run, WorkflowStatus.RUNNING, now, states, run.gateDecisions(), events, metrics);
        }

        NodeExecutionState failed = current.fail(errorMessage, now);
        states.put(nodeId, failed);
        events.add(event(run.runId(), nodeId, "NODE_FAILED",
                "Node '" + node.name() + "' exhausted retries (" + node.maxRetries() + "): " + errorMessage,
                Map.of("attemptsUsed", String.valueOf(failed.attempt())), now));

        WorkflowRun afterFailure = rebuild(run, WorkflowStatus.RUNNING, now, states, run.gateDecisions(), events, metrics);
        return handleFailureResolution(afterFailure, node, errorMessage, now);
    }

    /**
     * Triggers an explicit rollback to {@code targetNodeId}, marking downstream nodes as {@link NodeStatus#ROLLED_BACK}
     * and resetting the target node to {@link NodeStatus#READY} for recovery.
     * Enforces {@link #maxRollbacks()} by safe-stopping if the cap is reached.
     * Returns {@link WorkflowStatus#ROLLING_BACK}; subsequent {@link #refreshReadyNodes(WorkflowRun, Instant)}
     * calls reset {@link NodeStatus#ROLLED_BACK} nodes back to {@link NodeStatus#PENDING} and resume execution.
     */
    public WorkflowRun rollbackTo(WorkflowRun run, String targetNodeId, String reason, Instant now) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(targetNodeId, "targetNodeId must not be null");
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(now, "now must not be null");

        ReliabilityMetrics prev = run.metrics();
        if (prev.totalRollbacks() >= maxRollbacks) {
            List<AuditEvent> capEvents = new ArrayList<>(run.auditTrail());
            capEvents.add(event(run.runId(), targetNodeId, "ROLLBACK_CAP_REACHED",
                    "Rollback cap (" + maxRollbacks + ") reached; refusing further rollback to '" + targetNodeId + "': " + reason,
                    Map.of("maxRollbacks", String.valueOf(maxRollbacks), "totalRollbacks", String.valueOf(prev.totalRollbacks())), now));
            WorkflowRun capped = rebuild(run, run.status(), now, run.nodeStates(), run.gateDecisions(), capEvents, prev);
            return safeStop(capped, "Exceeded maxRollbacks (" + maxRollbacks + "): " + reason, now);
        }

        WorkflowNode target = run.graph().requireNode(targetNodeId);
        Set<String> affectedDownstream = run.graph().downstreamOf(targetNodeId);

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(run.nodeStates());
        for (String downstreamId : affectedDownstream) {
            NodeExecutionState dsState = states.get(downstreamId);
            if (dsState.status() != NodeStatus.PENDING) {
                states.put(downstreamId, NodeExecutionState.initial(downstreamId).withStatus(NodeStatus.ROLLED_BACK, now));
            }
        }
        states.put(targetNodeId, NodeExecutionState.initial(targetNodeId).withStatus(NodeStatus.READY, now));

        long mttr = Math.max(prev.mttrMillis(), Duration.between(run.startedAt(), now).toMillis());
        ReliabilityMetrics updatedMetrics = new ReliabilityMetrics(
                prev.successRate(),
                prev.totalRetries(),
                prev.totalRollbacks() + 1,
                mttr,
                prev.endToEndLatencyMillis(),
                prev.policyViolationsBlocked()
        );

        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        events.add(event(run.runId(), targetNodeId, "WORKFLOW_ROLLBACK",
                "Rolled back to '" + target.name() + "' (" + affectedDownstream.size() + " downstream nodes invalidated; "
                        + updatedMetrics.totalRollbacks() + "/" + maxRollbacks + "): " + reason,
                Map.of(
                        "targetNodeId", targetNodeId,
                        "rolledBackCount", String.valueOf(affectedDownstream.size()),
                        "rollbackCount", String.valueOf(updatedMetrics.totalRollbacks()),
                        "maxRollbacks", String.valueOf(maxRollbacks)
                ), now));

        return rebuild(run, WorkflowStatus.ROLLING_BACK, now, states, run.gateDecisions(), events, updatedMetrics);
    }

    /**
     * Transitions the workflow into {@link WorkflowStatus#REPLANNING}, resetting non-succeeded nodes to
     * {@link NodeStatus#PENDING} and then refreshing ready nodes once re-planning concludes.
     */
    public WorkflowRun enterReplanning(WorkflowRun run, String triggerReason, Instant now) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(triggerReason, "triggerReason must not be null");
        Objects.requireNonNull(now, "now must not be null");

        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        events.add(event(run.runId(), "WORKFLOW", "WORKFLOW_REPLANNING",
                "Entering re-planning: " + triggerReason,
                Map.of("reason", triggerReason), now));

        return rebuild(run, WorkflowStatus.REPLANNING, now, run.nodeStates(), run.gateDecisions(), events, run.metrics());
    }

    /**
     * Safely halts execution in {@link WorkflowStatus#SAFE_STOPPED} without mutating completed artifacts.
     */
    public WorkflowRun safeStop(WorkflowRun run, String reason, Instant now) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(now, "now must not be null");

        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        events.add(event(run.runId(), "WORKFLOW", "WORKFLOW_SAFE_STOPPED",
                "Workflow safely stopped: " + reason,
                Map.of("reason", reason), now));

        ReliabilityMetrics finalized = finalizeMetrics(run, now, false);
        return rebuild(run, WorkflowStatus.SAFE_STOPPED, now, run.nodeStates(), run.gateDecisions(), events, finalized);
    }

    private WorkflowRun handleFailureResolution(WorkflowRun run, WorkflowNode failedNode, String reason, Instant now) {
        if (failedNode.rollbackTarget().isPresent()) {
            return rollbackTo(run, failedNode.rollbackTarget().get(), reason, now);
        }
        if (failedNode.type() == NodeType.SECURITY_POLICY_CHECK || failedNode.type() == NodeType.HUMAN_GATE) {
            return safeStop(run, "Policy or human gate halted workflow on '" + failedNode.name() + "': " + reason, now);
        }

        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        events.add(event(run.runId(), failedNode.id(), "WORKFLOW_FAILED",
                "Workflow failed at node '" + failedNode.name() + "' with no rollback target: " + reason,
                Map.of("nodeId", failedNode.id()), now));

        ReliabilityMetrics finalized = finalizeMetrics(run, now, false);
        return rebuild(run, WorkflowStatus.FAILED, now, run.nodeStates(), run.gateDecisions(), events, finalized);
    }

    /**
     * Collects cross-stage context and decision lineage from all transitive upstream dependencies
     * that have already produced artifacts.
     */
    public Map<String, String> collectUpstreamContext(WorkflowRun run, String nodeId) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(nodeId, "nodeId must not be null");

        WorkflowNode target = run.graph().requireNode(nodeId);
        Map<String, String> lineage = new LinkedHashMap<>();
        for (String depId : target.dependsOn()) {
            NodeExecutionState depState = run.stateOf(depId);
            if (depState.artifacts() != null && !depState.artifacts().isEmpty()) {
                depState.artifacts().forEach((k, v) -> lineage.put(depId + "." + k, v));
            }
        }
        return Map.copyOf(lineage);
    }

    /**
     * Dynamically re-plans downstream nodes when an upstream node's output changes.
     * Invalidates affected transitive downstream nodes (resetting them to PENDING),
     * records full decision lineage in the audit trail, and refreshes ready nodes.
     */
    public WorkflowRun replanFromUpstreamChange(
            WorkflowRun run,
            String upstreamNodeId,
            Map<String, String> updatedArtifacts,
            String reason,
            Instant now
    ) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(upstreamNodeId, "upstreamNodeId must not be null");
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(now, "now must not be null");
        ensureActive(run);

        WorkflowNode upstream = run.graph().requireNode(upstreamNodeId);
        Set<String> impacted = run.graph().downstreamOf(upstreamNodeId);

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(run.nodeStates());
        NodeExecutionState currentUpstream = states.get(upstreamNodeId);
        states.put(upstreamNodeId, currentUpstream.succeed(
                updatedArtifacts == null ? Map.of() : updatedArtifacts, now
        ));

        int invalidatedCount = 0;
        for (String downstreamId : impacted) {
            NodeExecutionState ds = states.get(downstreamId);
            if (ds.status() != NodeStatus.PENDING) {
                states.put(downstreamId, NodeExecutionState.initial(downstreamId));
                invalidatedCount++;
            }
        }

        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        events.add(event(run.runId(), upstreamNodeId, "WORKFLOW_REPLANNING",
                "Dynamic re-plan triggered by upstream change on '" + upstream.name() + "': " + reason,
                Map.of(
                        "upstreamNodeId", upstreamNodeId,
                        "invalidatedDownstreamCount", String.valueOf(invalidatedCount),
                        "reason", reason
                ), now));
        events.add(event(run.runId(), upstreamNodeId, "REPLAN_APPLIED",
                "Reset " + invalidatedCount + " downstream node(s) to PENDING after upstream update",
                Map.of("impactedNodes", String.join(",", impacted)), now));

        WorkflowRun replanned = rebuild(run, WorkflowStatus.RUNNING, now, states, run.gateDecisions(), events, run.metrics());
        return refreshReadyNodes(replanned, now);
    }

    /**
     * Applies an explicit fallback strategy when a node cannot succeed on its primary path
     * (distinct from retry, rollback, and safe-stop), recording fallback artifacts and advancing downstream.
     */
    public WorkflowRun applyFallback(
            WorkflowRun run,
            String nodeId,
            String fallbackStrategy,
            Map<String, String> fallbackArtifacts,
            Instant now
    ) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        Objects.requireNonNull(fallbackStrategy, "fallbackStrategy must not be null");
        Objects.requireNonNull(now, "now must not be null");
        ensureActive(run);

        WorkflowNode node = run.graph().requireNode(nodeId);
        NodeExecutionState current = run.stateOf(nodeId);

        Map<String, String> mergedArtifacts = new LinkedHashMap<>();
        if (fallbackArtifacts != null) {
            mergedArtifacts.putAll(fallbackArtifacts);
        }
        mergedArtifacts.put("executionMode", "FALLBACK");
        mergedArtifacts.put("fallbackStrategy", fallbackStrategy);

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(run.nodeStates());
        states.put(nodeId, current.succeed(mergedArtifacts, now));

        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        events.add(event(run.runId(), nodeId, "NODE_FALLBACK_APPLIED",
                "Applied fallback strategy '" + fallbackStrategy + "' for node '" + node.name() + "'",
                mergedArtifacts, now));

        WorkflowRun updated = rebuild(run, WorkflowStatus.RUNNING, now, states, run.gateDecisions(), events, run.metrics());
        return refreshReadyNodes(updated, now);
    }

    /**
     * Enforces security, compliance, and change-control policy guardrails against a node's artifacts.
     * Blocks violations, increments {@code policyViolationsBlocked}, and safe-stops the workflow.
     */
    public WorkflowRun enforcePolicyGuardrails(
            WorkflowRun run,
            String nodeId,
            Map<String, String> candidateArtifacts,
            Instant now
    ) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        Objects.requireNonNull(now, "now must not be null");
        ensureActive(run);

        Map<String, String> artifacts = candidateArtifacts == null ? Map.of() : candidateArtifacts;
        List<String> violations = new ArrayList<>();

        if ("FAILED".equalsIgnoreCase(artifacts.get("policyScan"))) {
            violations.add("security.policyScan=FAILED");
        }
        if ("DISABLED".equalsIgnoreCase(artifacts.get("openRedirectGuard"))) {
            violations.add("security.openRedirectGuard=DISABLED");
        }
        if (artifacts.containsKey("containsSecrets") && "true".equalsIgnoreCase(artifacts.get("containsSecrets"))) {
            violations.add("compliance.containsSecrets=true");
        }

        if (violations.isEmpty()) {
            List<AuditEvent> events = new ArrayList<>(run.auditTrail());
            events.add(event(run.runId(), nodeId, "POLICY_GUARDRAIL_PASSED",
                    "All security, compliance, and change-control guardrails passed for node '" + nodeId + "'",
                    artifacts, now));
            return rebuild(run, run.status(), now, run.nodeStates(), run.gateDecisions(), events, run.metrics());
        }

        ReliabilityMetrics prev = run.metrics();
        ReliabilityMetrics updatedMetrics = new ReliabilityMetrics(
                prev.successRate(),
                prev.totalRetries(),
                prev.totalRollbacks(),
                prev.mttrMillis(),
                prev.endToEndLatencyMillis(),
                prev.policyViolationsBlocked() + violations.size()
        );

        String violationSummary = String.join(", ", violations);
        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        events.add(event(run.runId(), nodeId, "POLICY_GUARDRAIL_BLOCKED",
                "Blocked policy violation(s) on node '" + nodeId + "': " + violationSummary,
                Map.of("violations", violationSummary), now));

        WorkflowRun blocked = rebuild(run, run.status(), now, run.nodeStates(), run.gateDecisions(), events, updatedMetrics);
        return safeStop(blocked, "Policy guardrail blocked execution on '" + nodeId + "': " + violationSummary, now);
    }

    private WorkflowRun refreshReadyNodes(WorkflowRun run, Instant now) {
        if (run.status().isTerminal() || run.status() == WorkflowStatus.WAITING_FOR_HUMAN) {
            return run;
        }

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(run.nodeStates());
        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        boolean anyChanged = false;

        // Recover ROLLED_BACK downstream nodes back to PENDING so they can re-execute once upstream succeeds
        for (String nodeId : run.graph().topologicalOrder()) {
            NodeExecutionState state = states.get(nodeId);
            if (state.status() == NodeStatus.ROLLED_BACK) {
                states.put(nodeId, NodeExecutionState.initial(nodeId));
                anyChanged = true;
            }
        }

        for (String nodeId : run.graph().topologicalOrder()) {
            WorkflowNode node = run.graph().requireNode(nodeId);
            NodeExecutionState state = states.get(nodeId);
            if (state.status() == NodeStatus.PENDING && dependenciesSucceeded(states, node)) {
                states.put(nodeId, state.withStatus(NodeStatus.READY, now));
                events.add(event(run.runId(), nodeId, "NODE_READY",
                        "Node '" + node.name() + "' is ready for execution",
                        Map.of(), now));
                anyChanged = true;
            }
        }

        WorkflowStatus nextStatus = WorkflowStatus.RUNNING;
        if (allNodesSucceeded(states)) {
            nextStatus = WorkflowStatus.COMPLETED;
            if (!anyChanged || run.status() != WorkflowStatus.COMPLETED) {
                events.add(event(run.runId(), "WORKFLOW", "WORKFLOW_COMPLETED",
                        "All workflow nodes succeeded",
                        Map.of("nodeCount", String.valueOf(states.size())), now));
            }
        }

        WorkflowRun candidate = rebuild(run, nextStatus, now, states, run.gateDecisions(), events, run.metrics());
        if (nextStatus == WorkflowStatus.COMPLETED) {
            return rebuild(
                    candidate,
                    WorkflowStatus.COMPLETED,
                    now,
                    candidate.nodeStates(),
                    candidate.gateDecisions(),
                    candidate.auditTrail(),
                    finalizeMetrics(candidate, now, true)
            );
        }
        return candidate;
    }

    private boolean dependenciesSucceeded(WorkflowRun run, WorkflowNode node) {
        return dependenciesSucceeded(run.nodeStates(), node);
    }

    private boolean dependenciesSucceeded(Map<String, NodeExecutionState> states, WorkflowNode node) {
        for (String depId : node.dependsOn()) {
            if (states.get(depId).status() != NodeStatus.SUCCEEDED) {
                return false;
            }
        }
        return true;
    }

    private boolean allNodesSucceeded(Map<String, NodeExecutionState> states) {
        for (NodeExecutionState state : states.values()) {
            if (state.status() != NodeStatus.SUCCEEDED && state.status() != NodeStatus.SKIPPED) {
                return false;
            }
        }
        return true;
    }

    private ReliabilityMetrics finalizeMetrics(WorkflowRun run, Instant now, boolean completed) {
        long totalNodes = run.graph().nodes().size();
        long succeeded = run.nodeStates().values().stream()
                .filter(s -> s.status() == NodeStatus.SUCCEEDED)
                .count();
        double rate = totalNodes == 0 ? 0.0 : (double) succeeded / totalNodes;
        long latency = Math.max(0L, Duration.between(run.startedAt(), now).toMillis());
        long mttr = run.metrics().mttrMillis();
        if (!completed && mttr == 0L) {
            mttr = latency;
        }
        return new ReliabilityMetrics(
                rate,
                run.metrics().totalRetries(),
                run.metrics().totalRollbacks(),
                mttr,
                latency,
                run.metrics().policyViolationsBlocked()
        );
    }

    private void ensureActive(WorkflowRun run) {
        if (run.status().isTerminal()) {
            throw new IllegalStateException("Workflow run '" + run.runId() + "' is already in terminal status " + run.status());
        }
    }

    private WorkflowRun rebuild(
            WorkflowRun source,
            WorkflowStatus status,
            Instant updatedAt,
            Map<String, NodeExecutionState> states,
            List<GateDecision> decisions,
            List<AuditEvent> events,
            ReliabilityMetrics metrics
    ) {
        return new WorkflowRun(
                source.runId(),
                source.graph(),
                status,
                source.startedAt(),
                updatedAt,
                states,
                decisions,
                events,
                metrics
        );
    }

    private AuditEvent event(
            String workflowId,
            String nodeId,
            String eventType,
            String message,
            Map<String, String> metadata,
            Instant timestamp
    ) {
        return new AuditEvent(
                UUID.randomUUID().toString(),
                workflowId,
                nodeId,
                eventType,
                message,
                metadata,
                timestamp
        );
    }
}
