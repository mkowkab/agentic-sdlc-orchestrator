package com.orchestrator.engine;

import com.orchestrator.domain.AuditEvent;
import com.orchestrator.domain.GateDecision;
import com.orchestrator.domain.NodeExecutionState;
import com.orchestrator.domain.ReliabilityMetrics;
import com.orchestrator.domain.WorkflowNode;
import com.orchestrator.domain.WorkflowStatus;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable snapshot of a single workflow run's execution states, gates, audit log, and metrics.
 */
public record WorkflowRun(
        String runId,
        WorkflowGraph graph,
        WorkflowStatus status,
        Instant startedAt,
        Instant updatedAt,
        Map<String, NodeExecutionState> nodeStates,
        List<GateDecision> gateDecisions,
        List<AuditEvent> auditTrail,
        ReliabilityMetrics metrics
) {
    public WorkflowRun {
        Objects.requireNonNull(runId, "runId must not be null");
        Objects.requireNonNull(graph, "graph must not be null");
        Objects.requireNonNull(status, "status must not be null");
        Objects.requireNonNull(startedAt, "startedAt must not be null");
        Objects.requireNonNull(updatedAt, "updatedAt must not be null");
        Objects.requireNonNull(nodeStates, "nodeStates must not be null");
        gateDecisions = gateDecisions == null ? List.of() : List.copyOf(gateDecisions);
        auditTrail = auditTrail == null ? List.of() : List.copyOf(auditTrail);
        metrics = metrics == null ? ReliabilityMetrics.zero() : metrics;

        Map<String, NodeExecutionState> copy = new LinkedHashMap<>();
        for (WorkflowNode node : graph.nodes()) {
            NodeExecutionState existing = nodeStates.get(node.id());
            copy.put(node.id(), existing != null ? existing : NodeExecutionState.initial(node.id()));
        }
        nodeStates = Collections.unmodifiableMap(copy);
    }

    public static WorkflowRun create(String runId, WorkflowGraph graph, Instant now) {
        Map<String, NodeExecutionState> initialStates = new LinkedHashMap<>();
        for (WorkflowNode node : graph.nodes()) {
            initialStates.put(node.id(), NodeExecutionState.initial(node.id()));
        }
        return new WorkflowRun(
                runId,
                graph,
                WorkflowStatus.CREATED,
                now,
                now,
                initialStates,
                List.of(),
                List.of(),
                ReliabilityMetrics.zero()
        );
    }

    public NodeExecutionState stateOf(String nodeId) {
        NodeExecutionState state = nodeStates.get(nodeId);
        if (state == null) {
            throw new IllegalArgumentException("Unknown node id in run: " + nodeId);
        }
        return state;
    }
}
