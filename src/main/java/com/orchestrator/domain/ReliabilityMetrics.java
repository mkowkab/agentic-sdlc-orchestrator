package com.orchestrator.domain;

/**
 * Quantitative reliability telemetry recorded per workflow run.
 */
public record ReliabilityMetrics(
        double successRate,
        int totalRetries,
        int totalRollbacks,
        long mttrMillis,
        long endToEndLatencyMillis,
        int policyViolationsBlocked
) {
    public static ReliabilityMetrics zero() {
        return new ReliabilityMetrics(0.0, 0, 0, 0L, 0L, 0);
    }
}
