package com.orchestrator.domain;

/**
 * Execution state of an individual DAG node.
 */
public enum NodeStatus {
    PENDING,
    READY,
    RUNNING,
    WAITING_APPROVAL,
    SUCCEEDED,
    FAILED,
    RETRYING,
    ROLLED_BACK,
    SKIPPED;

    public boolean isTerminal() {
        return this == SUCCEEDED || this == SKIPPED || this == ROLLED_BACK;
    }
}
