package com.orchestrator.shortener;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UrlShortenerServiceTest {

    @Test
    void shortensResolvesAndTracksAnalytics() {
        Instant fixed = Instant.parse("2026-12-30T10:00:00Z");
        Clock clock = Clock.fixed(fixed, ZoneOffset.UTC);
        UrlShortenerService service = new UrlShortenerService(clock, 50, Set.of("localhost"));

        UrlShortenerService.ShortLinkRecord created = service.shorten(
                "https://example.com/articles/agentic-sdlc",
                null,
                fixed.plusSeconds(3600)
        );

        assertEquals("https://example.com/articles/agentic-sdlc",
                service.resolveRedirect(created.code(), "user-1", "https://news.ycombinator.com"));
        assertEquals("https://example.com/articles/agentic-sdlc",
                service.resolveRedirect(created.code(), "user-1", null));
        assertEquals("https://example.com/articles/agentic-sdlc",
                service.resolveRedirect(created.code(), "user-2", "https://news.ycombinator.com"));

        UrlShortenerService.AnalyticsSnapshot stats = service.analytics(created.code());
        assertEquals(3L, stats.totalClicks());
        assertEquals(2L, stats.uniqueVisitors());
        assertEquals(2, stats.clicksByReferrer().get("https://news.ycombinator.com"));
        assertEquals(1, stats.clicksByReferrer().get("direct"));
        assertEquals(3, stats.clicksByDate().get(fixed.atZone(ZoneOffset.UTC).toLocalDate()));
    }

    @Test
    void customAliasAndIdempotentShorteningWorkAsExpected() {
        Instant fixed = Instant.parse("2026-12-30T10:00:00Z");
        UrlShortenerService service = new UrlShortenerService(Clock.fixed(fixed, ZoneOffset.UTC), 50, Set.of());

        UrlShortenerService.ShortLinkRecord first = service.shorten("https://example.org/docs", null, null);
        UrlShortenerService.ShortLinkRecord second = service.shorten("https://example.org/docs", null, null);
        assertEquals(first.code(), second.code());

        UrlShortenerService.ShortLinkRecord aliased = service.shorten("https://example.org/pricing", "pricing-2026", null);
        assertEquals("pricing-2026", aliased.code());
        assertThrows(IllegalArgumentException.class,
                () -> service.shorten("https://example.org/other", "pricing-2026", null));
        assertNotEquals(first.code(), aliased.code());
    }

    @Test
    void blocksUnsafeUrlsExpiredLinksAndRateLimitExcess() {
        Instant fixed = Instant.parse("2026-12-30T10:00:00Z");
        UrlShortenerService service = new UrlShortenerService(Clock.fixed(fixed, ZoneOffset.UTC), 2, Set.of("localhost"));

        assertThrows(IllegalArgumentException.class,
                () -> service.shorten("javascript:alert(1)", null, null));
        assertThrows(IllegalArgumentException.class,
                () -> service.shorten("http://localhost:8080/admin", null, null));

        UrlShortenerService.ShortLinkRecord expired = service.shorten(
                "https://example.com/temp",
                "temp-link",
                fixed.minusSeconds(10)
        );
        assertThrows(IllegalStateException.class,
                () -> service.resolveRedirect(expired.code(), "u1", null));

        UrlShortenerService.ShortLinkRecord active = service.shorten("https://example.com/ok", "ok-link", null);
        service.resolveRedirect(active.code(), "rate-user", null);
        service.resolveRedirect(active.code(), "rate-user", null);
        assertThrows(IllegalStateException.class,
                () -> service.resolveRedirect(active.code(), "rate-user", null));

        assertTrue(service.delete("ok-link"));
        assertFalse(service.delete("ok-link"));
    }

    @Test
    void retryHelperRetriesTransientFailuresAndFallsBackCleanly() {
        UrlShortenerService service = new UrlShortenerService();
        AtomicInteger attempts = new AtomicInteger();

        String recovered = service.executeWithRetry("kv-read", 2, () -> {
            if (attempts.incrementAndGet() < 2) {
                throw new IllegalStateException("transient timeout");
            }
            return "recovered-value";
        }, () -> "fallback-value");

        assertEquals("recovered-value", recovered);
        assertEquals(2, attempts.get());

        String fallbackUsed = service.executeWithRetry("kv-read-down", 1, () -> {
            throw new IllegalStateException("down");
        }, () -> "cached-fallback");

        assertEquals("cached-fallback", fallbackUsed);
    }
}
