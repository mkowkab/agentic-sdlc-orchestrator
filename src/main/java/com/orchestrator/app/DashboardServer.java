package com.orchestrator.app;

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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.stream.Stream;

public class DashboardServer {

    private final int port;
    private final Path dataDir;

    public DashboardServer(int port, Path dataDir) {
        this.port = port;
        this.dataDir = dataDir;
    }

    public static void main(String[] args) throws Exception {
        int port = 8080;
        Path dataDir = Path.of("data/runs");

        for (int i = 0; i < args.length; i++) {
            if ("--port".equals(args[i]) && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            } else if ("--data-dir".equals(args[i]) && i + 1 < args.length) {
                dataDir = Path.of(args[++i]);
            }
        }

        Files.createDirectories(dataDir);
        DashboardServer server = new DashboardServer(port, dataDir);
        server.start();
    }

    public void start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);

        server.createContext("/", this::handleIndex);
        server.createContext("/api/runs", this::handleRuns);
        server.createContext("/api/run/", this::handleSingleRun);

        server.setExecutor(Executors.newFixedThreadPool(4));
        server.start();
        System.out.println("Orchestrator Dashboard running at http://0.0.0.0:" + port + " (dataDir=" + dataDir + ")");
    }

    private void handleIndex(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"Method not allowed\"}");
            return;
        }

        try (InputStream is = DashboardServer.class.getResourceAsStream("/dashboard.html")) {
            if (is == null) {
                sendJson(exchange, 500, "{\"error\":\"dashboard.html not found on classpath\"}");
                return;
            }
            byte[] html = is.readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "text/html; charset=UTF-8");
            exchange.sendResponseHeaders(200, html.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(html);
            }
        }
    }

    private void handleRuns(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        if ("GET".equalsIgnoreCase(method)) {
            List<Path> runDirs;
            try (Stream<Path> stream = Files.list(dataDir)) {
                runDirs = stream
                        .filter(Files::isDirectory)
                        .sorted(Comparator.comparing((Path p) -> p.getFileName().toString()).reversed())
                        .toList();
            }

            List<String> items = new ArrayList<>();
            for (Path dir : runDirs) {
                String runId = escapeJson(dir.getFileName().toString());
                boolean hasState = Files.exists(dir.resolve("run-state.json"));
                boolean hasAudit = Files.exists(dir.resolve("audit-trail.jsonl"));
                items.add(String.format(
                        "{\"runId\":\"%s\",\"hasState\":%s,\"hasAudit\":%s}",
                        runId, hasState, hasAudit
                ));
            }
            sendJson(exchange, 200, "{\"runs\":[" + String.join(",", items) + "]}");
            return;
        }

        if ("POST".equalsIgnoreCase(method)) {
            Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
            String scenario = params.getOrDefault("scenario", "GREENFIELD").toUpperCase();
            boolean rejectGates = "true".equalsIgnoreCase(params.getOrDefault("rejectGates", "false"));
            String failNode = params.getOrDefault("failNode", "").trim();

            List<String> runnerArgs = new ArrayList<>();
            runnerArgs.add("--scenario");
            runnerArgs.add(scenario);
            runnerArgs.add("--data-dir");
            runnerArgs.add(dataDir.toString());
            if (rejectGates) {
                runnerArgs.add("--reject-gates");
            }
            if (!failNode.isEmpty()) {
                runnerArgs.add("--fail-node");
                runnerArgs.add(failNode);
            }

            try {
                OrchestratorRunner.main(runnerArgs.toArray(String[]::new));
                String latestRunId = findLatestRunId();
                sendJson(exchange, 200, "{\"status\":\"ok\",\"runId\":\"" + escapeJson(latestRunId) + "\"}");
            } catch (Exception ex) {
                sendJson(exchange, 500, "{\"error\":\"" + escapeJson(ex.getMessage()) + "\"}");
            }
            return;
        }

        sendJson(exchange, 405, "{\"error\":\"Method not allowed\"}");
    }

    private void handleSingleRun(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, "{\"error\":\"Method not allowed\"}");
            return;
        }

        String rawPath = exchange.getRequestURI().getPath();
        String remainder = rawPath.substring("/api/run/".length());
        String[] parts = remainder.split("/");
        if (parts.length == 0 || parts[0].isBlank()) {
            sendJson(exchange, 400, "{\"error\":\"Missing runId\"}");
            return;
        }

        String runId = parts[0];
        Path runDir = dataDir.resolve(runId).normalize();
        if (!runDir.startsWith(dataDir.normalize()) || !Files.isDirectory(runDir)) {
            sendJson(exchange, 404, "{\"error\":\"Run not found\"}");
            return;
        }

        if (parts.length >= 2 && "audit".equals(parts[1])) {
            Path auditFile = runDir.resolve("audit-trail.jsonl");
            if (!Files.exists(auditFile)) {
                sendJson(exchange, 404, "{\"error\":\"audit-trail.jsonl not found\"}");
                return;
            }
            List<String> lines = Files.readAllLines(auditFile, StandardCharsets.UTF_8).stream()
                    .filter(line -> !line.isBlank())
                    .toList();
            sendJson(exchange, 200, "{\"events\":[" + String.join(",", lines) + "]}");
            return;
        }

        Path stateFile = runDir.resolve("run-state.json");
        if (!Files.exists(stateFile)) {
            sendJson(exchange, 404, "{\"error\":\"run-state.json not found\"}");
            return;
        }

        byte[] jsonBytes = Files.readAllBytes(stateFile);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
        exchange.sendResponseHeaders(200, jsonBytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(jsonBytes);
        }
    }

    private String findLatestRunId() throws IOException {
        try (Stream<Path> stream = Files.list(dataDir)) {
            return stream
                    .filter(Files::isDirectory)
                    .max(Comparator.comparingLong(p -> p.toFile().lastModified()))
                    .map(p -> p.getFileName().toString())
                    .orElse("");
        }
    }

    private Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> map = new HashMap<>();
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

    private void sendJson(HttpExchange exchange, int statusCode, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private String escapeJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
