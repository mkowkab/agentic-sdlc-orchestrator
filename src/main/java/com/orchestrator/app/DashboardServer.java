package com.orchestrator.app;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.orchestrator.domain.AuditEvent;
import com.orchestrator.domain.GateDecision;
import com.orchestrator.domain.NodeExecutionState;
import com.orchestrator.domain.ReliabilityMetrics;
import com.orchestrator.domain.ScenarioType;
import com.orchestrator.domain.WorkflowNode;
import com.orchestrator.domain.WorkflowStatus;
import com.orchestrator.engine.OrchestrationEngine;
import com.orchestrator.engine.ScenarioGraphFactory;
import com.orchestrator.engine.WorkflowGraph;
import com.orchestrator.engine.WorkflowRun;
import com.orchestrator.execution.NodeExecutor;
import com.orchestrator.execution.SimulatedSdlcExecutor;
import com.orchestrator.persistence.WorkflowPersistenceStore;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.stream.Stream;

public final class DashboardServer {

    private final Path dataDir;
    private final int port;
    private final ObjectMapper mapper;
    private final ScenarioGraphFactory graphFactory;
    private final OrchestrationEngine engine;
    private final WorkflowPersistenceStore persistenceStore;
    private final OrchestratorRunner runner;
    private final Clock clock;

    abstract static class WorkflowRunMixin {
        @JsonIgnore
        abstract WorkflowGraph graph();
    }

    public DashboardServer(Path dataDir, int port) {
        this.dataDir = dataDir;
        this.port = port;
        this.clock = Clock.systemUTC();
        this.mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .addMixIn(WorkflowRun.class, WorkflowRunMixin.class);
        this.graphFactory = new ScenarioGraphFactory();
        this.engine = new OrchestrationEngine();
        this.persistenceStore = new WorkflowPersistenceStore(dataDir);
        this.runner = new OrchestratorRunner(
                this.graphFactory,
                this.engine,
                this.persistenceStore,
                this.clock
        );
    }

    public static void main(String[] args) throws IOException {
        Path dataDir = Path.of("data/runs");
        int port = 8080;
        for (int i = 0; i < args.length; i++) {
            if ("--data-dir".equals(args[i]) && i + 1 < args.length) {
                dataDir = Path.of(args[++i]);
            } else if ("--port".equals(args[i]) && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            }
        }
        Files.createDirectories(dataDir);
        DashboardServer server = new DashboardServer(dataDir, port);
        server.start();
    }

    public void start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(Executors.newCachedThreadPool());

        server.createContext("/", this::handleRoot);
        server.createContext("/api/runs", this::handleRuns);
        server.createContext("/api/run/", this::handleRunSubroutes);

        server.start();
    }

    private void handleRoot(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, Map.of("error", "Method not allowed"));
            return;
        }
        try (InputStream in = getClass().getResourceAsStream("/dashboard.html")) {
            if (in == null) {
                sendJson(exchange, 404, Map.of("error", "dashboard.html not found"));
                return;
            }
            byte[] html = in.readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "text/html; charset=UTF-8");
            exchange.sendResponseHeaders(200, html.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(html);
            }
        }
    }

    private void handleRuns(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod().toUpperCase(Locale.ROOT);
        if ("GET".equals(method)) {
            Files.createDirectories(dataDir);
            try (Stream<Path> stream = Files.list(dataDir)) {
                var runs = stream
                        .filter(Files::isDirectory)
                        .sorted(Comparator.comparing((Path p) -> p.getFileName().toString()).reversed())
                        .map(dir -> {
                            String runId = dir.getFileName().toString();
                            Map<String, Object> item = new LinkedHashMap<>();
                            item.put("runId", runId);
                            item.put("hasState", Files.exists(dir.resolve("run-state.json")));
                            item.put("hasAudit", Files.exists(dir.resolve("audit-trail.jsonl")));
                            return item;
                        })
                        .toList();
                sendJson(exchange, 200, Map.of("runs", runs));
            }
        } else if ("POST".equals(method)) {
            Map<String, String> query = parseQuery(exchange.getRequestURI().getRawQuery());
            ScenarioType scenario = ScenarioType.valueOf(
                    query.getOrDefault("scenario", "GREENFIELD").trim().toUpperCase(Locale.ROOT)
            );
            boolean rejectGates = Boolean.parseBoolean(query.getOrDefault("rejectGates", "false"));
            String failNode = query.getOrDefault("failNode", "").trim();

            Set<String> alwaysFail = new HashSet<>();
            if (!failNode.isEmpty()) {
                alwaysFail.add(failNode);
            }
            NodeExecutor executor = new SimulatedSdlcExecutor(Set.of(), alwaysFail);
            OrchestratorRunner.GateMode gateMode = rejectGates
                    ? OrchestratorRunner.GateMode.REJECT
                    : OrchestratorRunner.GateMode.PAUSE;

            WorkflowRun run = runner.runScenario(scenario, executor, gateMode, "lead-architect");
            sendJson(exchange, 200, Map.of(
                    "runId", run.runId(),
                    "status", run.status().name()
            ));
        } else {
            sendJson(exchange, 405, Map.of("error", "Method not allowed"));
        }
    }

    private void handleRunSubroutes(HttpExchange exchange) throws IOException {
        String rawPath = exchange.getRequestURI().getPath();
        String suffix = rawPath.substring("/api/run/".length());
        String[] parts = suffix.split("/");
        if (parts.length == 0 || parts[0].isBlank()) {
            sendJson(exchange, 400, Map.of("error", "Missing runId"));
            return;
        }
        String runId = URLDecoder.decode(parts[0], StandardCharsets.UTF_8);

        if (parts.length == 1 && "GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            Path stateFile = dataDir.resolve(runId).resolve("run-state.json");
            if (!Files.exists(stateFile)) {
                sendJson(exchange, 404, Map.of("error", "Run state not found"));
                return;
            }
            byte[] bytes = Files.readAllBytes(stateFile);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
            return;
        }

        if (parts.length == 2 && "audit".equals(parts[1]) && "GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            Path auditFile = dataDir.resolve(runId).resolve("audit-trail.jsonl");
            if (!Files.exists(auditFile)) {
                sendJson(exchange, 404, Map.of("error", "Audit trail not found"));
                return;
            }
            List<String> lines = Files.readAllLines(auditFile, StandardCharsets.UTF_8);
            List<JsonNode> events = lines.stream()
                    .filter(line -> !line.isBlank())
                    .map(this::parseJsonLine)
                    .toList();
            sendJson(exchange, 200, Map.of("events", events));
            return;
        }

        if (parts.length == 2 && "gate".equals(parts[1]) && "POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            handleGateDecision(exchange, runId);
            return;
        }

        sendJson(exchange, 404, Map.of("error", "Unknown endpoint"));
    }

    private JsonNode parseJsonLine(String line) {
        try {
            return mapper.readTree(line);
        } catch (IOException e) {
            throw new IllegalStateException("Invalid JSONL line", e);
        }
    }

    private WorkflowGraph reconstructGraph(JsonNode root, String runId) throws IOException {
        JsonNode graphNode = root.path("graph");
        String workflowId = graphNode.path("workflowId").asText("");
        if (workflowId.isBlank()) {
            workflowId = "wf-url-shortener-" + runId.split("-")[0].toLowerCase(Locale.ROOT);
        }

        String scenarioText = graphNode.path("scenarioType").asText("");
        if (scenarioText.isBlank()) {
            scenarioText = runId.split("-")[0].toUpperCase(Locale.ROOT);
        }
        ScenarioType scenarioType = ScenarioType.valueOf(scenarioText);

        JsonNode nodesById = graphNode.path("nodesById");
        if (nodesById.isObject() && nodesById.size() > 0) {
            List<WorkflowNode> parsedNodes = new ArrayList<>();
            var fields = nodesById.fields();
            while (fields.hasNext()) {
                var entry = fields.next();
                parsedNodes.add(mapper.treeToValue(entry.getValue(), WorkflowNode.class));
            }
            return new WorkflowGraph(workflowId, scenarioType, parsedNodes);
        }

        return graphFactory.build(scenarioType, workflowId);
    }

    private WorkflowRun loadWorkflowRun(Path stateFile, String runId) throws IOException {
        JsonNode root = mapper.readTree(stateFile.toFile());
        WorkflowGraph graph = reconstructGraph(root, runId);

        String parsedRunId = root.path("runId").asText(runId);
        WorkflowStatus status = WorkflowStatus.valueOf(root.path("status").asText("WAITING_FOR_HUMAN"));
        Instant startedAt = mapper.treeToValue(root.get("startedAt"), Instant.class);
        Instant updatedAt = mapper.treeToValue(root.get("updatedAt"), Instant.class);

        Map<String, NodeExecutionState> nodeStates = new LinkedHashMap<>();
        JsonNode statesNode = root.path("nodeStates");
        if (statesNode.isObject()) {
            var fields = statesNode.fields();
            while (fields.hasNext()) {
                var entry = fields.next();
                nodeStates.put(
                        entry.getKey(),
                        mapper.treeToValue(entry.getValue(), NodeExecutionState.class)
                );
            }
        }

        List<GateDecision> gateDecisions = new ArrayList<>();
        JsonNode gatesNode = root.path("gateDecisions");
        if (gatesNode.isArray()) {
            for (JsonNode g : gatesNode) {
                gateDecisions.add(mapper.treeToValue(g, GateDecision.class));
            }
        }

        List<AuditEvent> auditTrail = new ArrayList<>();
        JsonNode auditNode = root.path("auditTrail");
        if (auditNode.isArray()) {
            for (JsonNode ev : auditNode) {
                auditTrail.add(mapper.treeToValue(ev, AuditEvent.class));
            }
        }

        ReliabilityMetrics metrics = root.hasNonNull("metrics")
                ? mapper.treeToValue(root.get("metrics"), ReliabilityMetrics.class)
                : ReliabilityMetrics.zero();

        return new WorkflowRun(
                parsedRunId,
                graph,
                status,
                startedAt,
                updatedAt,
                nodeStates,
                gateDecisions,
                auditTrail,
                metrics
        );
    }

    private void handleGateDecision(HttpExchange exchange, String runId) throws IOException {
        try {
            Path stateFile = dataDir.resolve(runId).resolve("run-state.json");
            if (!Files.exists(stateFile)) {
                sendJson(exchange, 404, Map.of("error", "Run not found: " + runId));
                return;
            }
            WorkflowRun loaded = loadWorkflowRun(stateFile, runId);
            int previousAuditCount = loaded.auditTrail().size();

            byte[] rawBody = exchange.getRequestBody().readAllBytes();
            JsonNode body = rawBody.length > 0 ? mapper.readTree(rawBody) : mapper.createObjectNode();

            boolean approved = body.path("approved").asBoolean(false);
            String reviewer = body.path("reviewer").asText("lead-architect");
            String reason = body.path("reason").asText(approved ? "Approved via dashboard" : "Rejected via dashboard");
            String nodeId = body.path("nodeId").asText("");
            if (nodeId.isBlank()) {
                nodeId = loaded.nodeStates().entrySet().stream()
                        .filter(e -> "WAITING_APPROVAL".equals(e.getValue().status().name()))
                        .map(Map.Entry::getKey)
                        .findFirst()
                        .orElseThrow(() -> new IllegalArgumentException("No node waiting for approval in run " + runId));
            }

            Instant now = clock.instant();
            GateDecision decision = new GateDecision(nodeId, reviewer, approved, reason, now);
            WorkflowRun afterDecision = engine.recordGateDecision(loaded, decision, now);

            WorkflowRun finalRun;
            if (approved && afterDecision.status() != WorkflowStatus.SAFE_STOPPED && !afterDecision.status().isTerminal()) {
                NodeExecutor executor = new SimulatedSdlcExecutor(Set.of(), Set.of());
                finalRun = runner.resumeRun(afterDecision, executor, OrchestratorRunner.GateMode.PAUSE, reviewer);
            } else {
                if (previousAuditCount < afterDecision.auditTrail().size()) {
                    persistenceStore.appendAuditEvents(
                            afterDecision.runId(),
                            afterDecision.auditTrail().subList(previousAuditCount, afterDecision.auditTrail().size())
                    );
                }
                persistenceStore.saveRunSnapshot(afterDecision);
                finalRun = afterDecision;
            }

            sendJson(exchange, 200, Map.of(
                    "runId", finalRun.runId(),
                    "status", finalRun.status().name()
            ));
        } catch (Exception e) {
            e.printStackTrace();
            String msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
            sendJson(exchange, 400, Map.of("error", msg));
        }
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> map = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) {
            return map;
        }
        for (String pair : rawQuery.split("&")) {
            int idx = pair.indexOf('=');
            if (idx > 0) {
                String k = URLDecoder.decode(pair.substring(0, idx), StandardCharsets.UTF_8);
                String v = URLDecoder.decode(pair.substring(idx + 1), StandardCharsets.UTF_8);
                map.put(k, v);
            }
        }
        return map;
    }

    private void sendJson(HttpExchange exchange, int status, Object payload) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(payload);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }
}
