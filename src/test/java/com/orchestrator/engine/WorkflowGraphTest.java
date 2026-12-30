package com.orchestrator.engine;

import com.orchestrator.domain.NodeType;
import com.orchestrator.domain.ScenarioType;
import com.orchestrator.domain.WorkflowNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkflowGraphTest {

    @Test
    void detectsCycleInGraph() {
        WorkflowNode a = new WorkflowNode("a", "Node A", NodeType.SPECIFICATION, List.of("c"), 1, false, null);
        WorkflowNode b = new WorkflowNode("b", "Node B", NodeType.ARCHITECTURE, List.of("a"), 1, false, null);
        WorkflowNode c = new WorkflowNode("c", "Node C", NodeType.CODE_GENERATION, List.of("b"), 1, false, null);

        assertThrows(
                IllegalStateException.class,
                () -> new WorkflowGraph("wf-cycle", ScenarioType.GREENFIELD, List.of(a, b, c))
        );
    }

    @Test
    void rejectsUnknownDependencyAndRollbackTarget() {
        WorkflowNode badDep = new WorkflowNode(
                "arch", "Architecture", NodeType.ARCHITECTURE, List.of("missing-spec"), 1, false, null
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkflowGraph("wf-bad-dep", ScenarioType.GREENFIELD, List.of(badDep))
        );

        WorkflowNode spec = new WorkflowNode("spec", "Spec", NodeType.SPECIFICATION, List.of(), 1, false, null);
        WorkflowNode badRollback = new WorkflowNode(
                "deploy", "Deploy", NodeType.DEPLOYMENT, List.of("spec"), 1, false, "nonexistent-node"
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkflowGraph("wf-bad-rb", ScenarioType.GREENFIELD, List.of(spec, badRollback))
        );
    }

    @Test
    void computesTopologicalOrderAndTransitiveDownstreamNodes() {
        ScenarioGraphFactory factory = new ScenarioGraphFactory();
        WorkflowGraph graph = factory.build(ScenarioType.GREENFIELD, "wf-greenfield-topo");

        List<String> topo = graph.topologicalOrder();
        assertEquals(7, topo.size());
        assertTrue(topo.indexOf("spec-shortener") < topo.indexOf("arch-shortener"));
        assertTrue(topo.indexOf("arch-shortener") < topo.indexOf("codegen-shortener"));
        assertTrue(topo.indexOf("codegen-shortener") < topo.indexOf("test-shortener"));

        Set<String> downstreamFromArch = graph.downstreamOf("arch-shortener");
        assertTrue(downstreamFromArch.containsAll(List.of(
                "codegen-shortener", "test-shortener", "sec-policy-check", "human-release-gate", "deploy-shortener"
        )));
    }
}
