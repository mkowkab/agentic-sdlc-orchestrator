package com.orchestrator.persistence;

import com.orchestrator.domain.ScenarioType;
import com.orchestrator.engine.OrchestrationEngine;
import com.orchestrator.engine.ScenarioGraphFactory;
import com.orchestrator.engine.WorkflowGraph;
import com.orchestrator.engine.WorkflowRun;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkflowPersistenceStoreTest {

    @Test
    void persistsRunSnapshotJsonAndAppendsAuditJsonl(@TempDir Path tempDir) throws Exception {
        ScenarioGraphFactory factory = new ScenarioGraphFactory();
        OrchestrationEngine engine = new OrchestrationEngine();
        WorkflowPersistenceStore store = new WorkflowPersistenceStore(tempDir);

        Instant t0 = Instant.parse("2026-12-29T18:10:00Z");
        WorkflowGraph graph = factory.build(ScenarioType.BROWNFIELD, "wf-persist");
        WorkflowRun initial = WorkflowRun.create("run-persist-1", graph, t0);
        WorkflowRun started = engine.start(initial, t0.plusSeconds(1));

        Path snapshotPath = store.saveRunSnapshot(started);
        Path auditPath = store.appendAuditEvents(started.runId(), started.auditTrail());

        assertTrue(Files.exists(snapshotPath));
        assertTrue(Files.exists(auditPath));

        String json = Files.readString(snapshotPath);
        assertTrue(json.contains("\"runId\" : \"run-persist-1\""));
        assertTrue(json.contains("\"scenarioType\" : \"BROWNFIELD\""));

        List<String> lines = Files.readAllLines(auditPath);
        assertFalse(lines.isEmpty());
        assertEquals(started.auditTrail().size(), lines.size());
    }
}
