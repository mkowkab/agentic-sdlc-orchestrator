package com.shortener.app;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.time.Instant;
import java.util.Map;

@RestController
public class ShortLinkController {

    private final ShortLinkService service;

    public ShortLinkController(ShortLinkService service) {
        this.service = service;
    }

    public record CreateLinkRequest(String longUrl, String customAlias, Instant expiresAt) {}

    @PostMapping("/api/v1/links")
    public ResponseEntity<?> create(@RequestBody CreateLinkRequest req) {
        try {
            ShortLinkEntity created = service.shorten(req.longUrl(), req.customAlias(), req.expiresAt());
            return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                    "code", created.getCode(),
                    "longUrl", created.getLongUrl(),
                    "createdAt", created.getCreatedAt(),
                    "expiresAt", created.getExpiresAt()
            ));
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(Map.of("error", ex.getMessage()));
        }
    }

    @GetMapping("/api/v1/links/{code}")
    public ResponseEntity<?> metadata(@PathVariable String code) {
        return service.findByCode(code)
                .<ResponseEntity<?>>map(link -> ResponseEntity.ok(Map.of(
                        "code", link.getCode(),
                        "longUrl", link.getLongUrl(),
                        "createdAt", link.getCreatedAt(),
                        "expiresAt", link.getExpiresAt(),
                        "totalClicks", link.getTotalClicks()
                )))
                .orElseGet(() -> ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", "Not found")));
    }

    @GetMapping("/api/v1/links/{code}/analytics")
    public ResponseEntity<?> analytics(@PathVariable String code) {
        return service.findByCode(code)
                .<ResponseEntity<?>>map(link -> ResponseEntity.ok(Map.of(
                        "code", link.getCode(),
                        "totalClicks", link.getTotalClicks(),
                        "expiredArchived", link.isExpiredArchiveFlag()
                )))
                .orElseGet(() -> ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", "Not found")));
    }

    @DeleteMapping("/api/v1/links/{code}")
    public ResponseEntity<?> delete(@PathVariable String code) {
        boolean removed = service.delete(code);
        return removed
                ? ResponseEntity.ok(Map.of("deleted", true, "code", code))
                : ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", "Not found"));
    }

    @GetMapping("/{code}")
    public ResponseEntity<?> redirect(
            @PathVariable String code,
            @RequestHeader(value = "X-Visitor-Id", required = false) String visitorId
    ) {
        try {
            String targetUrl = service.resolveAndRecordClick(code, visitorId);
            return ResponseEntity.status(HttpStatus.FOUND)
                    .location(URI.create(targetUrl))
                    .build();
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", ex.getMessage()));
        } catch (IllegalStateException ex) {
            return ResponseEntity.status(HttpStatus.GONE).body(Map.of("error", ex.getMessage()));
        }
    }
}
