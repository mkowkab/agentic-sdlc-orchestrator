package com.orchestrator.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.orchestrator.domain.AuditEvent;
import com.orchestrator.engine.WorkflowRun;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Objects;

/**
 * Persists workflow run snapshots as JSON and appends audit lineage events as JSON Lines (JSONL).
 */
public final class WorkflowPersistenceStore {

    private final Path baseDirectory;
    private final ObjectMapper objectMapper;

    public WorkflowPersistenceStore(Path baseDirectory) {
        this.baseDirectory = Objects.requireNonNull(baseDirectory, "baseDirectory must not be null");
        this.objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .enable(SerializationFeature.INDENT_OUTPUT)
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    public Path runDirectory(String runId) {
        Objects.requireNonNull(runId, "runId must not be null");
        return baseDirectory.resolve(runId);
    }

    public Path saveRunSnapshot(WorkflowRun run) {
        Objects.requireNonNull(run, "run must not be null");
        try {
            Path dir = runDirectory(run.runId());
            Files.createDirectories(dir);
            Path snapshotFile = dir.resolve("run-state.json");
            byte[] payload = objectMapper.writeValueAsBytes(run);
            Files.write(
                    snapshotFile,
                    payload,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE
            );
            return snapshotFile;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist run snapshot for " + run.runId(), e);
        }
    }

    public WorkflowRun loadRunSnapshot(String runId) {
        Objects.requireNonNull(runId, "runId must not be null");
        Path snapshotFile = runDirectory(runId).resolve("run-state.json");
        if (!Files.exists(snapshotFile)) {
            throw new IllegalArgumentException("Run snapshot not found for runId: " + runId);
        }
        try {
            return objectMapper.readValue(snapshotFile.toFile(), WorkflowRun.class);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load run snapshot for " + runId, e);
        }
    }

    public Path appendAuditEvents(String runId, List<AuditEvent> events) {
        Objects.requireNonNull(runId, "runId must not be null");
        Objects.requireNonNull(events, "events must not be null");
        try {
            Path dir = runDirectory(runId);
            Files.createDirectories(dir);
            Path auditFile = dir.resolve("audit-trail.jsonl");
            if (events.isEmpty()) {
                if (!Files.exists(auditFile)) {
                    Files.createFile(auditFile);
                }
                return auditFile;
            }

            ObjectMapper lineMapper = objectMapper.copy().disable(SerializationFeature.INDENT_OUTPUT);
            StringBuilder sb = new StringBuilder();
            for (AuditEvent event : events) {
                sb.append(lineMapper.writeValueAsString(event)).append(System.lineSeparator());
            }
            Files.writeString(
                    auditFile,
                    sb.toString(),
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND,
                    StandardOpenOption.WRITE
            );
            return auditFile;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append audit events for " + runId, e);
        }
    }
}
