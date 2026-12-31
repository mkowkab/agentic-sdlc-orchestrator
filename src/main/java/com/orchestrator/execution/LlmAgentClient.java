package com.orchestrator.execution;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Generates stage outputs (specification, code, verification notes) via an LLM API
 * when configured, falling back deterministically to recorded responses when no key is set.
 */
public interface LlmAgentClient {

    String generate(String stage, String prompt, String scenarioKey);

    static LlmAgentClient createDefault() {
        String geminiKey = System.getenv("GEMINI_API_KEY");
        String openAiKey = System.getenv("OPENAI_API_KEY");
        RecordedLlmAgentClient recorded = new RecordedLlmAgentClient();

        if (geminiKey != null && !geminiKey.isBlank()) {
            return new GeminiHttpAgentClient(geminiKey.trim(), recorded);
        }
        if (openAiKey != null && !openAiKey.isBlank()) {
            return new OpenAiHttpAgentClient(openAiKey.trim(), recorded);
        }
        return recorded;
    }

    final class RecordedLlmAgentClient implements LlmAgentClient {
        @Override
        public String generate(String stage, String prompt, String scenarioKey) {
            Objects.requireNonNull(stage, "stage must not be null");
            String normalizedStage = stage.toLowerCase();
            String normalizedScenario = scenarioKey == null ? "greenfield" : scenarioKey.toLowerCase();

            String resourcePath = "/agent-recordings/" + normalizedScenario + "-" + normalizedStage + ".md";
            try (InputStream is = RecordedLlmAgentClient.class.getResourceAsStream(resourcePath)) {
                if (is != null) {
                    return new String(is.readAllBytes(), StandardCharsets.UTF_8);
                }
            } catch (IOException ignored) {
                // Fall back to built-in deterministic recording below
            }

            return switch (normalizedStage) {
                case "specification" -> """
                        # URL Shortener Technical Specification (%s)
                        - Requirement: Shorten valid HTTP/HTTPS URLs into collision-resistant short codes, resolve redirects, and record click analytics.
                        - Validation: Reject blank or non-HTTP/HTTPS URLs; normalize and validate syntax before code generation.
                        - Determinism & Testing: Provide a pure code/validator component covered by automated unit tests.
                        """.formatted(normalizedScenario.toUpperCase());

                case "code_generation" -> """
                        package com.orchestrator.generated;

                        import java.net.URI;
                        import java.nio.charset.StandardCharsets;
                        import java.security.MessageDigest;
                        import java.security.NoSuchAlgorithmException;
                        import java.util.Locale;

                        /**
                         * Generated short-link helper supporting deterministic code generation and URL validation.
                         */
                        public final class GeneratedShortCodeService {

                            private static final char[] ALPHABET =
                                    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz".toCharArray();
                            private static final int CODE_LENGTH = 8;

                            public String validateAndNormalizeUrl(String rawUrl) {
                                if (rawUrl == null || rawUrl.isBlank()) {
                                    throw new IllegalArgumentException("Target URL must not be blank");
                                }
                                URI uri = URI.create(rawUrl.trim());
                                String scheme = uri.getScheme();
                                if (scheme == null || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))) {
                                    throw new IllegalArgumentException("Only http and https URLs are supported");
                                }
                                if (uri.getHost() == null || uri.getHost().isBlank()) {
                                    throw new IllegalArgumentException("Target URL must include a valid host");
                                }
                                return uri.toString();
                            }

                            public String generateShortCode(String rawUrl) {
                                String normalized = validateAndNormalizeUrl(rawUrl);
                                byte[] digest = sha256(normalized.getBytes(StandardCharsets.UTF_8));
                                StringBuilder out = new StringBuilder(CODE_LENGTH);
                                for (int i = 0; i < CODE_LENGTH; i++) {
                                    int idx = Byte.toUnsignedInt(digest[i]) % ALPHABET.length;
                                    out.append(ALPHABET[idx]);
                                }
                                return out.toString().toLowerCase(Locale.ROOT);
                            }

                            private static byte[] sha256(byte[] input) {
                                try {
                                    return MessageDigest.getInstance("SHA-256").digest(input);
                                } catch (NoSuchAlgorithmException e) {
                                    throw new IllegalStateException("SHA-256 unavailable", e);
                                }
                            }
                        }
                        """;

                default -> """
                        # Verification Notes (%s)
                        Verified generated short-link validator and code generator against valid and invalid URLs.
                        """.formatted(normalizedScenario.toUpperCase());
            };
        }
    }

    final class GeminiHttpAgentClient implements LlmAgentClient {
        private final String apiKey;
        private final LlmAgentClient fallback;
        private final HttpClient httpClient;
        private final ObjectMapper mapper = new ObjectMapper();

        public GeminiHttpAgentClient(String apiKey, LlmAgentClient fallback) {
            this.apiKey = apiKey;
            this.fallback = fallback;
            this.httpClient = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(10))
                    .build();
        }

        @Override
        public String generate(String stage, String prompt, String scenarioKey) {
            try {
                URI uri = URI.create("https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=" + apiKey);
                Map<String, Object> body = Map.of(
                        "contents", List.of(Map.of("parts", List.of(Map.of("text", prompt))))
                );
                String jsonBody = mapper.writeValueAsString(body);
                HttpRequest request = HttpRequest.newBuilder(uri)
                        .header("Content-Type", "application/json")
                        .timeout(Duration.ofSeconds(25))
                        .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                        .build();
                HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() >= 200 && response.statusCode() < 300) {
                    JsonNode root = mapper.readTree(response.body());
                    String text = root.path("candidates").path(0).path("content").path("parts").path(0).path("text").asText("");
                    if (!text.isBlank()) {
                        return stripCodeFences(text);
                    }
                }
            } catch (Exception ignored) {
                // Fall back to recorded response when offline or rate-limited
            }
            return fallback.generate(stage, prompt, scenarioKey);
        }
    }

    final class OpenAiHttpAgentClient implements LlmAgentClient {
        private final String apiKey;
        private final LlmAgentClient fallback;
        private final HttpClient httpClient;
        private final ObjectMapper mapper = new ObjectMapper();

        public OpenAiHttpAgentClient(String apiKey, LlmAgentClient fallback) {
            this.apiKey = apiKey;
            this.fallback = fallback;
            this.httpClient = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(10))
                    .build();
        }

        @Override
        public String generate(String stage, String prompt, String scenarioKey) {
            try {
                URI uri = URI.create("https://api.openai.com/v1/chat/completions");
                Map<String, Object> body = Map.of(
                        "model", "gpt-4o-mini",
                        "temperature", 0.1,
                        "messages", List.of(
                                Map.of("role", "system", "content", "You are a senior Java software engineer. Output clean artifacts without markdown fences."),
                                Map.of("role", "user", "content", prompt)
                        )
                );
                String jsonBody = mapper.writeValueAsString(body);
                HttpRequest request = HttpRequest.newBuilder(uri)
                        .header("Authorization", "Bearer " + apiKey)
                        .header("Content-Type", "application/json")
                        .timeout(Duration.ofSeconds(25))
                        .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                        .build();
                HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() >= 200 && response.statusCode() < 300) {
                    JsonNode root = mapper.readTree(response.body());
                    String text = root.path("choices").path(0).path("message").path("content").asText("");
                    if (!text.isBlank()) {
                        return stripCodeFences(text);
                    }
                }
            } catch (Exception ignored) {
                // Fall back to recorded response when offline or rate-limited
            }
            return fallback.generate(stage, prompt, scenarioKey);
        }
    }

    private static String stripCodeFences(String raw) {
        String trimmed = raw.trim();
        if (trimmed.startsWith("```")) {
            int firstNewline = trimmed.indexOf('\n');
            if (firstNewline > 0) {
                trimmed = trimmed.substring(firstNewline + 1);
            }
            if (trimmed.endsWith("```")) {
                trimmed = trimmed.substring(0, trimmed.length() - 3);
            }
        }
        return trimmed.trim();
    }
}
