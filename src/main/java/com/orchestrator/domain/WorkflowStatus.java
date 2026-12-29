package com.orchestrator.domain;

/**
 * Macro lifecycle state of an orchestrated workflow run.
 */
public enum WorkflowStatus {
    CREATED,
    RUNNING,
    WAITING_FOR_HUMAN,
    REPLANNING,
    ROLLING_BACK,
    SAFE_STOPPED,
    COMPLETED,
    FAILED;

    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED || this == SAFE_STOPPED;
    }
}
