package com.orchestrator.domain;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable audit record for a human-in-the-loop (HITL) or policy gate decision.
 */
public record GateDecision(
        String nodeId,
        String reviewer,
        boolean approved,
        String rationale,
        Instant decidedAt
) {
    public GateDecision {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        Objects.requireNonNull(reviewer, "reviewer must not be null");
        Objects.requireNonNull(rationale, "rationale must not be null");
        Objects.requireNonNull(decidedAt, "decidedAt must not be null");
    }
}
