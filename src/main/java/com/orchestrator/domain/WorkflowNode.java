package com.orchestrator.domain;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Static definition of a node in the workflow DAG.
 */
public record WorkflowNode(
        String id,
        String name,
        NodeType type,
        List<String> dependsOn,
        int maxRetries,
        boolean requiresHumanApproval,
        String rollbackTargetNodeId
) {
    public WorkflowNode {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(name, "name must not be null");
        Objects.requireNonNull(type, "type must not be null");
        dependsOn = dependsOn == null ? List.of() : List.copyOf(dependsOn);
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be >= 0");
        }
    }

    public Optional<String> rollbackTarget() {
        return Optional.ofNullable(rollbackTargetNodeId);
    }
}
