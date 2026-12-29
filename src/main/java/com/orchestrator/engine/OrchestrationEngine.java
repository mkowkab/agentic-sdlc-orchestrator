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
     * Completes a {@link NodeStatus#RUNNING} node with produced artifacts and schedules newly unblocked nodes.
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

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(run.nodeStates());
        states.put(nodeId, current.succeed(artifacts, now));

        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        events.add(event(run.runId(), nodeId, "NODE_SUCCEEDED",
                "Completed node '" + node.name() + "'",
                artifacts == null ? Map.of() : artifacts, now));

        WorkflowRun updated = rebuild(run, WorkflowStatus.RUNNING, now, states, run.gateDecisions(), events, run.metrics());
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
     */
    public WorkflowRun rollbackTo(WorkflowRun run, String targetNodeId, String reason, Instant now) {
        Objects.requireNonNull(run, "run must not be null");
        Objects.requireNonNull(targetNodeId, "targetNodeId must not be null");
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(now, "now must not be null");

        WorkflowNode target = run.graph().requireNode(targetNodeId);
        Set<String> affectedDownstream = run.graph().downstreamOf(targetNodeId);

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(run.nodeStates());
        for (String downstreamId : affectedDownstream) {
            NodeExecutionState dsState = states.get(downstreamId);
            if (dsState.status() != NodeStatus.PENDING) {
                states.put(downstreamId, dsState.withStatus(NodeStatus.ROLLED_BACK, now));
            }
        }
        states.put(targetNodeId, NodeExecutionState.initial(targetNodeId).withStatus(NodeStatus.READY, now));

        ReliabilityMetrics prev = run.metrics();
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
                "Rolled back to '" + target.name() + "' (" + affectedDownstream.size() + " downstream nodes invalidated): " + reason,
                Map.of("targetNodeId", targetNodeId, "rolledBackCount", String.valueOf(affectedDownstream.size())), now));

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

    private WorkflowRun refreshReadyNodes(WorkflowRun run, Instant now) {
        if (run.status().isTerminal() || run.status() == WorkflowStatus.WAITING_FOR_HUMAN) {
            return run;
        }

        Map<String, NodeExecutionState> states = new LinkedHashMap<>(run.nodeStates());
        List<AuditEvent> events = new ArrayList<>(run.auditTrail());
        boolean anyChanged = false;

        for (String nodeId : run.graph().topologicalOrder()) {
            WorkflowNode node = run.graph().requireNode(nodeId);
            NodeExecutionState state = states.get(nodeId);
            if (state.status() == NodeStatus.PENDING && dependenciesSucceeded(run, node)) {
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
        for (String depId : node.dependsOn()) {
            if (run.stateOf(depId).status() != NodeStatus.SUCCEEDED) {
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
