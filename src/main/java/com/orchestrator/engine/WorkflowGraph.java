package com.orchestrator.engine;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.orchestrator.domain.ScenarioType;
import com.orchestrator.domain.WorkflowNode;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Validated Directed Acyclic Graph (DAG) of {@link WorkflowNode} definitions for a scenario.
 */
@JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY, getterVisibility = JsonAutoDetect.Visibility.NONE)
public final class WorkflowGraph {

    private final String workflowId;
    private final ScenarioType scenarioType;
    private final Map<String, WorkflowNode> nodesById;

    @JsonIgnore
    private final Map<String, List<String>> dependentsByNodeId;

    @JsonIgnore
    private final List<String> topologicalOrder;

    public WorkflowGraph(String workflowId, ScenarioType scenarioType, List<WorkflowNode> nodes) {
        this.workflowId = Objects.requireNonNull(workflowId, "workflowId must not be null");
        this.scenarioType = Objects.requireNonNull(scenarioType, "scenarioType must not be null");
        Objects.requireNonNull(nodes, "nodes must not be null");
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("WorkflowGraph must contain at least one node");
        }

        Map<String, WorkflowNode> map = new LinkedHashMap<>();
        for (WorkflowNode node : nodes) {
            if (map.putIfAbsent(node.id(), node) != null) {
                throw new IllegalArgumentException("Duplicate node id in graph: " + node.id());
            }
        }

        Map<String, List<String>> dependents = new LinkedHashMap<>();
        for (String id : map.keySet()) {
            dependents.put(id, new ArrayList<>());
        }

        for (WorkflowNode node : map.values()) {
            for (String depId : node.dependsOn()) {
                if (!map.containsKey(depId)) {
                    throw new IllegalArgumentException(
                            "Node '" + node.id() + "' depends on unknown node '" + depId + "'"
                    );
                }
                dependents.get(depId).add(node.id());
            }
            node.rollbackTarget().ifPresent(targetId -> {
                if (!map.containsKey(targetId)) {
                    throw new IllegalArgumentException(
                            "Node '" + node.id() + "' references unknown rollback target '" + targetId + "'"
                    );
                }
            });
        }

        this.nodesById = Collections.unmodifiableMap(map);
        Map<String, List<String>> immutableDependents = new LinkedHashMap<>();
        dependents.forEach((k, v) -> immutableDependents.put(k, List.copyOf(v)));
        this.dependentsByNodeId = Collections.unmodifiableMap(immutableDependents);
        this.topologicalOrder = computeTopologicalOrder(this.nodesById, this.dependentsByNodeId);
    }

    public String workflowId() {
        return workflowId;
    }

    public ScenarioType scenarioType() {
        return scenarioType;
    }

    public List<WorkflowNode> nodes() {
        return List.copyOf(nodesById.values());
    }

    public Optional<WorkflowNode> findNode(String nodeId) {
        return Optional.ofNullable(nodesById.get(nodeId));
    }

    public WorkflowNode requireNode(String nodeId) {
        WorkflowNode node = nodesById.get(nodeId);
        if (node == null) {
            throw new IllegalArgumentException("Unknown node id: " + nodeId);
        }
        return node;
    }

    public List<String> dependentsOf(String nodeId) {
        return dependentsByNodeId.getOrDefault(nodeId, List.of());
    }

    public List<String> topologicalOrder() {
        return topologicalOrder;
    }

    /**
     * Returns all transitive downstream node IDs reachable from {@code rootNodeId}.
     */
    public Set<String> downstreamOf(String rootNodeId) {
        requireNode(rootNodeId);
        Set<String> visited = new HashSet<>();
        Deque<String> queue = new ArrayDeque<>(dependentsOf(rootNodeId));
        while (!queue.isEmpty()) {
            String current = queue.removeFirst();
            if (visited.add(current)) {
                queue.addAll(dependentsOf(current));
            }
        }
        return Collections.unmodifiableSet(visited);
    }

    private static List<String> computeTopologicalOrder(
            Map<String, WorkflowNode> nodes,
            Map<String, List<String>> dependents
    ) {
        // 0 = unvisited, 1 = visiting (on current DFS stack), 2 = visited
        Map<String, Integer> visitState = new HashMap<>();
        List<String> postOrder = new ArrayList<>(nodes.size());

        for (String nodeId : nodes.keySet()) {
            if (visitState.getOrDefault(nodeId, 0) == 0) {
                dfs(nodeId, nodes, dependents, visitState, postOrder);
            }
        }

        Collections.reverse(postOrder);
        return List.copyOf(postOrder);
    }

    private static void dfs(
            String currentId,
            Map<String, WorkflowNode> nodes,
            Map<String, List<String>> dependents,
            Map<String, Integer> visitState,
            List<String> postOrder
    ) {
        visitState.put(currentId, 1);
        for (String nextId : dependents.getOrDefault(currentId, List.of())) {
            int state = visitState.getOrDefault(nextId, 0);
            if (state == 1) {
                throw new IllegalStateException("Cycle detected in workflow DAG involving node '" + nextId + "'");
            }
            if (state == 0) {
                dfs(nextId, nodes, dependents, visitState, postOrder);
            }
        }
        visitState.put(currentId, 2);
        postOrder.add(currentId);
    }
}
