package com.orchestrator.domain;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Append-only lineage event capturing every orchestration state transition and policy action.
 */
public record AuditEvent(
        String eventId,
        String workflowId,
        String nodeId,
        String eventType,
        String message,
        Map<String, String> metadata,
        Instant timestamp
) {
    public AuditEvent {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(workflowId, "workflowId must not be null");
        Objects.requireNonNull(eventType, "eventType must not be null");
        Objects.requireNonNull(message, "message must not be null");
        Objects.requireNonNull(timestamp, "timestamp must not be null");
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }
}
