package com.orchestrator.shortener;

import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * URL Shortener domain service providing core link lifecycle operations,
 * click/referrer/daily analytics, and reliability guardrails (validation,
 * open-redirect protection, rate limiting, and bounded retries).
 */
public final class UrlShortenerService {

    private static final String ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    private static final int DEFAULT_CODE_LENGTH = 7;

    private final Clock clock;
    private final int maxRequestsPerMinute;
    private final Set<String> blockedRedirectHosts;
    private final AtomicLong sequence = new AtomicLong(100_000L);

    private final Map<String, ShortLinkRecord> linksByCode = new ConcurrentHashMap<>();
    private final Map<String, String> codeByNormalizedUrl = new ConcurrentHashMap<>();
    private final Map<String, Deque<Instant>> rateLimitWindows = new ConcurrentHashMap<>();

    public UrlShortenerService() {
        this(Clock.systemUTC(), 120, Set.of("localhost", "127.0.0.1", "0.0.0.0"));
    }

    public UrlShortenerService(Clock clock, int maxRequestsPerMinute, Set<String> blockedRedirectHosts) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        if (maxRequestsPerMinute <= 0) {
            throw new IllegalArgumentException("maxRequestsPerMinute must be positive");
        }
        this.maxRequestsPerMinute = maxRequestsPerMinute;
        this.blockedRedirectHosts = blockedRedirectHosts == null
                ? Set.of()
                : Set.copyOf(blockedRedirectHosts);
    }

    public ShortLinkRecord shorten(String longUrl, String customAlias, Instant expiresAt) {
        Objects.requireNonNull(longUrl, "longUrl must not be null");
        URI uri = validateAndNormalizeUri(longUrl);
        String normalized = uri.toString();
        Instant now = clock.instant();

        if (customAlias == null || customAlias.isBlank()) {
            String existingCode = codeByNormalizedUrl.get(normalized);
            if (existingCode != null) {
                ShortLinkRecord existing = linksByCode.get(existingCode);
                if (existing != null && !existing.isExpired(now)) {
                    return existing;
                }
            }
        }

        String code = resolveShortCode(customAlias);
        ShortLinkRecord record = new ShortLinkRecord(code, normalized, now, expiresAt);
        linksByCode.put(code, record);
        if (customAlias == null || customAlias.isBlank()) {
            codeByNormalizedUrl.put(normalized, code);
        }
        return record;
    }

    public String resolveRedirect(String code, String visitorId, String referrer) {
        Objects.requireNonNull(code, "code must not be null");
        enforceRateLimit(visitorId == null || visitorId.isBlank() ? "anonymous" : visitorId);

        ShortLinkRecord record = linksByCode.get(code);
        if (record == null) {
            throw new IllegalArgumentException("Short code not found: " + code);
        }
        Instant now = clock.instant();
        if (record.isExpired(now)) {
            throw new IllegalStateException("Short link expired for code: " + code);
        }
        record.recordClick(visitorId, referrer, now);
        return record.longUrl();
    }

    public ShortLinkRecord getMetadata(String code) {
        ShortLinkRecord record = linksByCode.get(Objects.requireNonNull(code, "code must not be null"));
        if (record == null) {
            throw new IllegalArgumentException("Short code not found: " + code);
        }
        return record;
    }

    public boolean delete(String code) {
        Objects.requireNonNull(code, "code must not be null");
        ShortLinkRecord removed = linksByCode.remove(code);
        if (removed == null) {
            return false;
        }
        codeByNormalizedUrl.remove(removed.longUrl(), code);
        return true;
    }

    public AnalyticsSnapshot analytics(String code) {
        return getMetadata(code).analyticsSnapshot();
    }

    public <T> T executeWithRetry(String operationName, int maxRetries, Supplier<T> action, Supplier<T> fallback) {
        Objects.requireNonNull(operationName, "operationName must not be null");
        Objects.requireNonNull(action, "action must not be null");
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must not be negative");
        }

        RuntimeException lastError = null;
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            try {
                return action.get();
            } catch (RuntimeException ex) {
                lastError = ex;
            }
        }
        if (fallback != null) {
            return fallback.get();
        }
        throw new IllegalStateException(
                "Operation '" + operationName + "' failed after " + (maxRetries + 1) + " attempt(s)",
                lastError
        );
    }

    private URI validateAndNormalizeUri(String rawUrl) {
        URI uri;
        try {
            uri = URI.create(rawUrl.trim());
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException("Invalid URL syntax: " + rawUrl, ex);
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("http") && !scheme.equals("https")) {
            throw new IllegalArgumentException("Only http and https URLs are allowed");
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("URL must include a valid host");
        }
        String normalizedHost = host.toLowerCase(Locale.ROOT);
        if (blockedRedirectHosts.contains(normalizedHost)) {
            throw new IllegalArgumentException("Blocked redirect target host: " + normalizedHost);
        }
        return uri;
    }

    private String resolveShortCode(String customAlias) {
        if (customAlias != null && !customAlias.isBlank()) {
            String trimmed = customAlias.trim();
            if (!trimmed.matches("[A-Za-z0-9_-]{3,32}")) {
                throw new IllegalArgumentException("Custom alias must be 3-32 alphanumeric/dash/underscore characters");
            }
            if (linksByCode.containsKey(trimmed)) {
                throw new IllegalArgumentException("Custom alias already in use: " + trimmed);
            }
            return trimmed;
        }

        while (true) {
            long id = sequence.getAndIncrement();
            String candidate = encodeBase62(id, DEFAULT_CODE_LENGTH);
            if (!linksByCode.containsKey(candidate)) {
                return candidate;
            }
        }
    }

    private void enforceRateLimit(String clientKey) {
        Instant now = clock.instant();
        Instant cutoff = now.minusSeconds(60);
        Deque<Instant> window = rateLimitWindows.computeIfAbsent(clientKey, ignored -> new ArrayDeque<>());
        synchronized (window) {
            while (!window.isEmpty() && window.peekFirst().isBefore(cutoff)) {
                window.pollFirst();
            }
            if (window.size() >= maxRequestsPerMinute) {
                throw new IllegalStateException("Rate limit exceeded for client '" + clientKey + "'");
            }
            window.addLast(now);
        }
    }

    static String encodeBase62(long value, int minLength) {
        long num = Math.abs(value);
        StringBuilder sb = new StringBuilder();
        while (num > 0) {
            int idx = (int) (num % ALPHABET.length());
            sb.append(ALPHABET.charAt(idx));
            num /= ALPHABET.length();
        }
        while (sb.length() < minLength) {
            sb.append(ALPHABET.charAt(0));
        }
        return sb.reverse().toString();
    }

    public record AnalyticsSnapshot(
            String code,
            long totalClicks,
            long uniqueVisitors,
            Map<String, Integer> clicksByReferrer,
            Map<LocalDate, Integer> clicksByDate
    ) {
        public AnalyticsSnapshot {
            clicksByReferrer = Map.copyOf(clicksByReferrer);
            clicksByDate = Map.copyOf(clicksByDate);
        }
    }

    public static final class ShortLinkRecord {
        private final String code;
        private final String longUrl;
        private final Instant createdAt;
        private final Instant expiresAt;
        private final AtomicLong totalClicks = new AtomicLong(0);
        private final Set<String> uniqueVisitorIds = ConcurrentHashMap.newKeySet();
        private final ConcurrentHashMap<String, AtomicInteger> referrerCounts = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<LocalDate, AtomicInteger> dailyCounts = new ConcurrentHashMap<>();

        public ShortLinkRecord(String code, String longUrl, Instant createdAt, Instant expiresAt) {
            this.code = code;
            this.longUrl = longUrl;
            this.createdAt = createdAt;
            this.expiresAt = expiresAt;
        }

        public String code() {
            return code;
        }

        public String longUrl() {
            return longUrl;
        }

        public Instant createdAt() {
            return createdAt;
        }

        public Instant expiresAt() {
            return expiresAt;
        }

        public boolean isExpired(Instant at) {
            return expiresAt != null && !at.isBefore(expiresAt);
        }

        void recordClick(String visitorId, String referrer, Instant at) {
            totalClicks.incrementAndGet();
            if (visitorId != null && !visitorId.isBlank()) {
                uniqueVisitorIds.add(visitorId.trim());
            }
            String refKey = (referrer == null || referrer.isBlank()) ? "direct" : referrer.trim();
            referrerCounts.computeIfAbsent(refKey, ignored -> new AtomicInteger()).incrementAndGet();
            LocalDate day = at.atZone(ZoneOffset.UTC).toLocalDate();
            dailyCounts.computeIfAbsent(day, ignored -> new AtomicInteger()).incrementAndGet();
        }

        public AnalyticsSnapshot analyticsSnapshot() {
            Map<String, Integer> referrers = new ConcurrentHashMap<>();
            referrerCounts.forEach((k, v) -> referrers.put(k, v.get()));

            Map<LocalDate, Integer> days = new ConcurrentHashMap<>();
            dailyCounts.forEach((k, v) -> days.put(k, v.get()));

            return new AnalyticsSnapshot(
                    code,
                    totalClicks.get(),
                    uniqueVisitorIds.size(),
                    referrers,
                    days
            );
        }

        public List<String> sampleVisitors() {
            return List.copyOf(uniqueVisitorIds);
        }
    }
}
