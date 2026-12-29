package com.orchestrator.engine;

import com.orchestrator.domain.NodeType;
import com.orchestrator.domain.ScenarioType;
import com.orchestrator.domain.WorkflowNode;

import java.util.List;
import java.util.Objects;

/**
 * Builds scenario-specific DAG definitions for the URL Shortener SDLC reference domain.
 */
public final class ScenarioGraphFactory {

    public WorkflowGraph build(ScenarioType scenarioType, String workflowId) {
        Objects.requireNonNull(scenarioType, "scenarioType must not be null");
        Objects.requireNonNull(workflowId, "workflowId must not be null");

        return switch (scenarioType) {
            case GREENFIELD -> greenfieldGraph(workflowId);
            case BROWNFIELD -> brownfieldGraph(workflowId);
            case AMBIGUOUS -> ambiguousGraph(workflowId);
        };
    }

    private WorkflowGraph greenfieldGraph(String workflowId) {
        List<WorkflowNode> nodes = List.of(
                new WorkflowNode("spec-shortener", "URL Shortener API & Collision Spec",
                        NodeType.SPECIFICATION, List.of(), 1, false, null),
                new WorkflowNode("arch-shortener", "Base62 / KV Storage Architecture",
                        NodeType.ARCHITECTURE, List.of("spec-shortener"), 1, false, "spec-shortener"),
                new WorkflowNode("codegen-shortener", "Implement Shorten & Redirect Service",
                        NodeType.CODE_GENERATION, List.of("arch-shortener"), 2, false, "arch-shortener"),
                new WorkflowNode("test-shortener", "Unit, Collision & Redirect Load Tests",
                        NodeType.TEST_VERIFICATION, List.of("codegen-shortener"), 2, false, "codegen-shortener"),
                new WorkflowNode("sec-policy-check", "Redirect Open-Redirect & Rate-Limit Policy",
                        NodeType.SECURITY_POLICY_CHECK, List.of("test-shortener"), 1, false, null),
                new WorkflowNode("human-release-gate", "Release Readiness Approval",
                        NodeType.HUMAN_GATE, List.of("sec-policy-check"), 0, true, null),
                new WorkflowNode("deploy-shortener", "Deploy URL Shortener Service",
                        NodeType.DEPLOYMENT, List.of("human-release-gate"), 1, false, "codegen-shortener")
        );
        return new WorkflowGraph(workflowId, ScenarioType.GREENFIELD, nodes);
    }

    private WorkflowGraph brownfieldGraph(String workflowId) {
        List<WorkflowNode> nodes = List.of(
                new WorkflowNode("audit-legacy", "Inspect Existing Short-Link Schema & Traffic",
                        NodeType.SPECIFICATION, List.of(), 1, false, null),
                new WorkflowNode("arch-migration", "Backward-Compatible Dual-Write Design",
                        NodeType.ARCHITECTURE, List.of("audit-legacy"), 1, false, "audit-legacy"),
                new WorkflowNode("codegen-adapter", "Implement Compatibility Layer & Redirect Path",
                        NodeType.CODE_GENERATION, List.of("arch-migration"), 2, false, "arch-migration"),
                new WorkflowNode("test-regression", "Backward-Compatibility & Latency Regression Suite",
                        NodeType.TEST_VERIFICATION, List.of("codegen-adapter"), 2, false, "codegen-adapter"),
                new WorkflowNode("sec-compat-gate", "Data Migration & Security Gate",
                        NodeType.HUMAN_GATE, List.of("test-regression", "sec-audit"), 0, true, null),
                new WorkflowNode("sec-audit", "Legacy Endpoint & Auth Policy Scan",
                        NodeType.SECURITY_POLICY_CHECK, List.of("codegen-adapter"), 1, false, null),
                new WorkflowNode("deploy-canary", "Canary Rollout with Instant Rollback Hook",
                        NodeType.DEPLOYMENT, List.of("sec-compat-gate"), 1, false, "codegen-adapter")
        );
        return new WorkflowGraph(workflowId, ScenarioType.BROWNFIELD, nodes);
    }

    private WorkflowGraph ambiguousGraph(String workflowId) {
        List<WorkflowNode> nodes = List.of(
                new WorkflowNode("replan-ambiguity", "Resolve TTL, Custom Alias & Analytics Ambiguities",
                        NodeType.REPLAN_ANALYSIS, List.of(), 1, false, null),
                new WorkflowNode("scope-clarification-gate", "Confirm Product Scope & SLA Assumptions",
                        NodeType.HUMAN_GATE, List.of("replan-ambiguity"), 0, true, null),
                new WorkflowNode("spec-clarified", "Synthesize Clarified Shortener Specification",
                        NodeType.SPECIFICATION, List.of("scope-clarification-gate"), 1, false, "replan-ambiguity"),
                new WorkflowNode("codegen-prototype", "Build Scoped Shortener Implementation",
                        NodeType.CODE_GENERATION, List.of("spec-clarified"), 2, false, "spec-clarified"),
                new WorkflowNode("test-contract", "Contract & Edge-Case Verification",
                        NodeType.TEST_VERIFICATION, List.of("codegen-prototype"), 2, false, "codegen-prototype"),
                new WorkflowNode("deploy-scoped", "Stage Scoped URL Shortener Release",
                        NodeType.DEPLOYMENT, List.of("test-contract"), 1, false, "codegen-prototype")
        );
        return new WorkflowGraph(workflowId, ScenarioType.AMBIGUOUS, nodes);
    }
}
