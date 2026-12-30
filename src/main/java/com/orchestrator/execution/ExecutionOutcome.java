package com.orchestrator.execution;

import java.util.Map;
import java.util.Objects;

/**
 * Result of executing a single workflow node attempt.
 */
public sealed interface ExecutionOutcome
        permits ExecutionOutcome.Success, ExecutionOutcome.Failure {

    record Success(Map<String, String> artifacts) implements ExecutionOutcome {
        public Success {
            artifacts = artifacts == null ? Map.of() : Map.copyOf(artifacts);
        }
    }

    record Failure(String errorMessage) implements ExecutionOutcome {
        public Failure {
            Objects.requireNonNull(errorMessage, "errorMessage must not be null");
        }
    }
}
