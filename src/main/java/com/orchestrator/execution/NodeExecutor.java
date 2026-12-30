package com.orchestrator.execution;

import com.orchestrator.domain.ScenarioType;
import com.orchestrator.domain.WorkflowNode;
import com.orchestrator.engine.WorkflowRun;

/**
 * Strategy interface for executing an SDLC workflow node within a run context.
 */
@FunctionalInterface
public interface NodeExecutor {
    ExecutionOutcome execute(WorkflowRun run, WorkflowNode node, ScenarioType scenario);
}
