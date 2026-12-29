package com.orchestrator.domain;

/**
 * Categorizes the role of a node within the SDLC DAG.
 */
public enum NodeType {
    SPECIFICATION,
    ARCHITECTURE,
    CODE_GENERATION,
    TEST_VERIFICATION,
    SECURITY_POLICY_CHECK,
    HUMAN_GATE,
    DEPLOYMENT,
    ROLLBACK_ACTION,
    REPLAN_ANALYSIS
}
