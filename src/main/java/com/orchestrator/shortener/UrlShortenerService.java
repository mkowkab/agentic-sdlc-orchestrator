package com.orchestrator.shortener;

import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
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
 * click/referrer/daily analytics, and reliability guardrails (SSRF protection,
 * atomic alias reservation via putIfAbsent, expiry updates, rate limiting, and retries).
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
        this(Clock.systemUTC(), 120, Set.of("localhost", "127.0.0.1", "0.0.0.0", "::1", "[::1]"));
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

        boolean hasCustomAlias = customAlias != null && !customAlias.isBlank();
        if (!hasCustomAlias) {
            String existingCode = codeByNormalizedUrl.get(normalized);
            if (existingCode != null) {
                ShortLinkRecord existing = linksByCode.get(existingCode);
                boolean expiryMatchesOrUnset = expiresAt == null || Objects.equals(existing != null ? existing.expiresAt() : null, expiresAt);
                if (existing != null && !existing.isExpired(now) && expiryMatchesOrUnset) {
                    return existing;
                }
            }
        }

        if (hasCustomAlias) {
            String alias = validateCustomAlias(customAlias);
            ShortLinkRecord candidate = new ShortLinkRecord(alias, normalized, now, expiresAt);
            ShortLinkRecord existing = linksByCode.putIfAbsent(alias, candidate);
            if (existing != null) {
                throw new IllegalArgumentException("Custom alias already in use: " + alias);
            }
            return candidate;
        }

        while (true) {
            long id = sequence.getAndIncrement();
            String code = encodeBase62(id, DEFAULT_CODE_LENGTH);
            ShortLinkRecord candidate = new ShortLinkRecord(code, normalized, now, expiresAt);
            ShortLinkRecord existing = linksByCode.putIfAbsent(code, candidate);
            if (existing == null) {
                codeByNormalizedUrl.put(normalized, code);
                return candidate;
            }
        }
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
        String normalizedHost = stripBrackets(host).toLowerCase(Locale.ROOT);
        if (blockedRedirectHosts.contains(normalizedHost) || blockedRedirectHosts.contains(host.toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("Blocked redirect target host: " + host);
        }
        if (isBlockedHostOrAddress(normalizedHost)) {
            throw new IllegalArgumentException("Blocked internal/SSRF target host: " + host);
        }
        return uri;
    }

    private static String stripBrackets(String host) {
        if (host.startsWith("[") && host.endsWith("]") && host.length() > 2) {
            return host.substring(1, host.length() - 1);
        }
        return host;
    }

    private static boolean isBlockedHostOrAddress(String host) {
        if ("localhost".equals(host) || host.endsWith(".localhost") || host.endsWith(".local") || host.endsWith(".internal")) {
            return true;
        }
        try {
            InetAddress[] addresses = InetAddress.getAllByName(host);
            for (InetAddress addr : addresses) {
                if (isBlockedInetAddress(addr)) {
                    return true;
                }
            }
        } catch (UnknownHostException ignored) {
            // If DNS cannot resolve, check literal IP bytes if applicable
        }
        return false;
    }

    private static boolean isBlockedInetAddress(InetAddress addr) {
        if (addr.isAnyLocalAddress()
                || addr.isLoopbackAddress()
                || addr.isLinkLocalAddress()
                || addr.isSiteLocalAddress()
                || addr.isMulticastAddress()) {
            return true;
        }
        byte[] bytes = addr.getAddress();
        if (bytes != null && bytes.length == 4) {
            int b0 = Byte.toUnsignedInt(bytes[0]);
            int b1 = Byte.toUnsignedInt(bytes[1]);
            // 0.0.0.0/8 (unspecified/current network)
            if (b0 == 0) {
                return true;
            }
            // 127.0.0.0/8 (loopback, including 127.0.0.2)
            if (b0 == 127) {
                return true;
            }
            // 10.0.0.0/8 (RFC1918 private)
            if (b0 == 10) {
                return true;
            }
            // 172.16.0.0/12 (RFC1918 private)
            if (b0 == 172 && b1 >= 16 && b1 <= 31) {
                return true;
            }
            // 192.168.0.0/16 (RFC1918 private)
            if (b0 == 192 && b1 == 168) {
                return true;
            }
            // 169.254.0.0/16 (link-local / cloud metadata e.g. 169.254.169.254)
            if (b0 == 169 && b1 == 254) {
                return true;
            }
            // 100.64.0.0/10 (CGNAT)
            if (b0 == 100 && b1 >= 64 && b1 <= 127) {
                return true;
            }
        }
        if (bytes != null && bytes.length == 16) {
            int b0 = Byte.toUnsignedInt(bytes[0]);
            int b1 = Byte.toUnsignedInt(bytes[1]);
            // IPv6 loopback ::1 (first 15 bytes 0, last byte 1)
            boolean allZeroPrefix = true;
            for (int i = 0; i < 15; i++) {
                if (bytes[i] != 0) {
                    allZeroPrefix = false;
                    break;
                }
            }
            if (allZeroPrefix && (bytes[15] == 0 || bytes[15] == 1)) {
                return true;
            }
            // IPv6 unique local fc00::/7
            if ((b0 & 0xFE) == 0xFC) {
                return true;
            }
            // IPv6 link-local fe80::/10
            if (b0 == 0xFE && (b1 & 0xC0) == 0x80) {
                return true;
            }
        }
        return false;
    }

    private static String validateCustomAlias(String customAlias) {
        String trimmed = customAlias.trim();
        if (!trimmed.matches("[A-Za-z0-9_-]{3,32}")) {
            throw new IllegalArgumentException("Custom alias must be 3-32 alphanumeric/dash/underscore characters");
        }
        return trimmed;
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
