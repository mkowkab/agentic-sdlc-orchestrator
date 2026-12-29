package com.orchestrator.domain;

/**
 * Supported SDLC orchestration scenarios with distinct DAG topologies and gate policies.
 */
public enum ScenarioType {
    GREENFIELD,
    BROWNFIELD,
    AMBIGUOUS
}
