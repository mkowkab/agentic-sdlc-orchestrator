package com.orchestrator.shortener;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;

/**
 * Exposes real HTTP endpoints for shortening URLs, resolving redirects,
 * inspecting metadata/analytics, and deleting short links.
 */
public final class ShortenerHttpServer {

    private final int port;
    private final UrlShortenerService service;
    private final ObjectMapper mapper;
    private HttpServer server;

    public ShortenerHttpServer(int port, UrlShortenerService service) {
        this.port = port;
        this.service = Objects.requireNonNull(service, "service must not be null");
        this.mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    public static void main(String[] args) throws IOException {
        int port = 8081;
        for (int i = 0; i < args.length; i++) {
            if ("--port".equals(args[i]) && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            }
        }
        ShortenerHttpServer httpServer = new ShortenerHttpServer(port, new UrlShortenerService());
        httpServer.start();
    }

    public void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);
        server.createContext("/api/v1/links", this::handleLinksApi);
        server.createContext("/", this::handleRedirect);
        server.setExecutor(Executors.newFixedThreadPool(8));
        server.start();
        System.out.println("URL Shortener HTTP API listening on http://0.0.0.0:" + port);
    }

    public void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    private void handleLinksApi(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath();
        String remainder = path.startsWith("/api/v1/links") ? path.substring("/api/v1/links".length()) : "";

        try {
            if (remainder.isEmpty() || "/".equals(remainder)) {
                if ("POST".equalsIgnoreCase(method)) {
                    String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                    JsonNode json = mapper.readTree(body);
                    String longUrl = json.path("longUrl").asText(null);
                    String customAlias = json.hasNonNull("customAlias") ? json.path("customAlias").asText(null) : null;
                    Instant expiresAt = json.hasNonNull("expiresAt") && !json.path("expiresAt").asText().isBlank()
                            ? Instant.parse(json.path("expiresAt").asText())
                            : null;

                    var record = service.shorten(longUrl, customAlias, expiresAt);
                    sendJson(exchange, 201, Map.of(
                            "code", record.code(),
                            "longUrl", record.longUrl(),
                            "createdAt", record.createdAt(),
                            "expiresAt", record.expiresAt()
                    ));
                    return;
                }
                sendJson(exchange, 405, Map.of("error", "Method not allowed"));
                return;
            }

            String trimmed = remainder.startsWith("/") ? remainder.substring(1) : remainder;
            String[] parts = trimmed.split("/");
            String code = parts[0];

            if (parts.length == 1) {
                if ("GET".equalsIgnoreCase(method)) {
                    var record = service.getMetadata(code);
                    sendJson(exchange, 200, Map.of(
                            "code", record.code(),
                            "longUrl", record.longUrl(),
                            "createdAt", record.createdAt(),
                            "expiresAt", record.expiresAt()
                    ));
                    return;
                }
                if ("DELETE".equalsIgnoreCase(method)) {
                    boolean deleted = service.delete(code);
                    if (!deleted) {
                        sendJson(exchange, 404, Map.of("error", "Short code not found"));
                        return;
                    }
                    sendJson(exchange, 200, Map.of("deleted", true, "code", code));
                    return;
                }
                sendJson(exchange, 405, Map.of("error", "Method not allowed"));
                return;
            }

            if (parts.length == 2 && "analytics".equals(parts[1]) && "GET".equalsIgnoreCase(method)) {
                var snap = service.analytics(code);
                sendJson(exchange, 200, snap);
                return;
            }

            sendJson(exchange, 404, Map.of("error", "Endpoint not found"));
        } catch (IllegalArgumentException ex) {
            sendJson(exchange, 400, Map.of("error", ex.getMessage()));
        } catch (IllegalStateException ex) {
            sendJson(exchange, 410, Map.of("error", ex.getMessage()));
        } catch (Exception ex) {
            sendJson(exchange, 500, Map.of("error", ex.getMessage()));
        }
    }

    private void handleRedirect(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, Map.of("error", "Method not allowed"));
            return;
        }
        String path = exchange.getRequestURI().getPath();
        String code = path.startsWith("/") ? path.substring(1) : path;
        if (code.isBlank() || code.contains("/")) {
            sendJson(exchange, 404, Map.of("error", "Short code not found"));
            return;
        }

        try {
            String visitorId = exchange.getRequestHeaders().getFirst("X-Visitor-Id");
            String referrer = exchange.getRequestHeaders().getFirst("Referer");
            String targetUrl = service.resolveRedirect(code, visitorId, referrer);
            exchange.getResponseHeaders().set("Location", targetUrl);
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        } catch (IllegalArgumentException ex) {
            sendJson(exchange, 404, Map.of("error", ex.getMessage()));
        } catch (IllegalStateException ex) {
            sendJson(exchange, 410, Map.of("error", ex.getMessage()));
        }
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
