package com.orchestrator.domain;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Mutable-via-copy runtime snapshot for a single node inside a workflow run.
 */
public record NodeExecutionState(
        String nodeId,
        NodeStatus status,
        int attempt,
        String lastError,
        Instant startedAt,
        Instant finishedAt,
        Map<String, String> artifacts
) {
    public NodeExecutionState {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        Objects.requireNonNull(status, "status must not be null");
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must be >= 0");
        }
        artifacts = artifacts == null ? Map.of() : Map.copyOf(artifacts);
    }

    public static NodeExecutionState initial(String nodeId) {
        return new NodeExecutionState(nodeId, NodeStatus.PENDING, 0, null, null, null, Map.of());
    }

    public NodeExecutionState withStatus(NodeStatus newStatus, Instant timestamp) {
        Instant newStarted = (this.startedAt == null && newStatus == NodeStatus.RUNNING)
                ? timestamp : this.startedAt;
        Instant newFinished = newStatus.isTerminal() || newStatus == NodeStatus.FAILED
                ? timestamp : this.finishedAt;
        return new NodeExecutionState(nodeId, newStatus, attempt, lastError, newStarted, newFinished, artifacts);
    }

    public NodeExecutionState nextRetry(String error, Instant timestamp) {
        return new NodeExecutionState(nodeId, NodeStatus.RETRYING, attempt + 1, error, startedAt, timestamp, artifacts);
    }

    public NodeExecutionState fail(String error, Instant timestamp) {
        return new NodeExecutionState(nodeId, NodeStatus.FAILED, attempt + 1, error, startedAt, timestamp, artifacts);
    }

    public NodeExecutionState succeed(Map<String, String> outputArtifacts, Instant timestamp) {
        return new NodeExecutionState(
                nodeId,
                NodeStatus.SUCCEEDED,
                attempt + 1,
                null,
                startedAt == null ? timestamp : startedAt,
                timestamp,
                outputArtifacts
        );
    }
}
