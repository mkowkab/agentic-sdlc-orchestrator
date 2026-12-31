package com.shortener.app;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class ShortLinkService {

    private static final String ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    private static final int DEFAULT_CODE_LENGTH = 7;

    private final ShortLinkRepository repository;
    private final Clock clock;
    private final AtomicLong sequence = new AtomicLong(100_000L);
    private final Set<String> reservedCodes = ConcurrentHashMap.newKeySet();

    public ShortLinkService(ShortLinkRepository repository) {
        this(repository, Clock.systemUTC());
    }

    public ShortLinkService(ShortLinkRepository repository, Clock clock) {
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Transactional
    public ShortLinkEntity shorten(String longUrl, String customAlias, Instant expiresAt) {
        Objects.requireNonNull(longUrl, "longUrl must not be null");
        String normalized = validateAndNormalizeUrl(longUrl);
        Instant now = clock.instant();

        boolean hasCustomAlias = customAlias != null && !customAlias.isBlank();
        if (!hasCustomAlias) {
            Optional<ShortLinkEntity> existingOpt = repository.findFirstByLongUrlOrderByCreatedAtDesc(normalized);
            if (existingOpt.isPresent()) {
                ShortLinkEntity existing = existingOpt.get();
                boolean notExpired = existing.getExpiresAt() == null || now.isBefore(existing.getExpiresAt());
                boolean expiryMatchesOrUnset = expiresAt == null || Objects.equals(existing.getExpiresAt(), expiresAt);
                if (notExpired && expiryMatchesOrUnset) {
                    return existing;
                }
            }
        }

        String code;
        if (hasCustomAlias) {
            code = validateCustomAlias(customAlias);
            if (!reservedCodes.add(code) || repository.findByCode(code).isPresent()) {
                throw new IllegalArgumentException("Custom alias already in use: " + code);
            }
        } else {
            while (true) {
                String candidate = encodeBase62(sequence.getAndIncrement(), DEFAULT_CODE_LENGTH);
                if (reservedCodes.add(candidate) && repository.findByCode(candidate).isEmpty()) {
                    code = candidate;
                    break;
                }
            }
        }

        try {
            return repository.save(new ShortLinkEntity(code, normalized, now, expiresAt));
        } catch (DataIntegrityViolationException ex) {
            reservedCodes.remove(code);
            throw new IllegalArgumentException("Short code conflict: " + code, ex);
        }
    }

    @Transactional
    public String resolveAndRecordClick(String code, String visitorId) {
        ShortLinkEntity link = repository.findByCode(code)
                .orElseThrow(() -> new IllegalArgumentException("Short code not found: " + code));
        Instant now = clock.instant();
        if (link.getExpiresAt() != null && !now.isBefore(link.getExpiresAt())) {
            throw new IllegalStateException("Short link expired for code: " + code);
        }
        link.incrementClicks();
        repository.save(link);
        return link.getLongUrl();
    }

    @Transactional(readOnly = true)
    public Optional<ShortLinkEntity> findByCode(String code) {
        return repository.findByCode(code);
    }

    @Transactional
    public boolean delete(String code) {
        return repository.findByCode(code).map(entity -> {
            reservedCodes.remove(code);
            repository.delete(entity);
            return true;
        }).orElse(false);
    }

    private static String validateAndNormalizeUrl(String rawUrl) {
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
        String cleanHost = host.startsWith("[") && host.endsWith("]") && host.length() > 2
                ? host.substring(1, host.length() - 1).toLowerCase(Locale.ROOT)
                : host.toLowerCase(Locale.ROOT);
        if (isBlockedHost(cleanHost)) {
            throw new IllegalArgumentException("Blocked internal/SSRF target host: " + host);
        }
        return uri.toString();
    }

    private static boolean isBlockedHost(String host) {
        if ("localhost".equals(host) || "0.0.0.0".equals(host) || "::1".equals(host)
                || host.endsWith(".localhost") || host.endsWith(".local") || host.endsWith(".internal")) {
            return true;
        }
        try {
            for (InetAddress addr : InetAddress.getAllByName(host)) {
                if (addr.isAnyLocalAddress() || addr.isLoopbackAddress()
                        || addr.isLinkLocalAddress() || addr.isSiteLocalAddress() || addr.isMulticastAddress()) {
                    return true;
                }
                byte[] b = addr.getAddress();
                if (b != null && b.length == 4) {
                    int b0 = Byte.toUnsignedInt(b[0]);
                    int b1 = Byte.toUnsignedInt(b[1]);
                    if (b0 == 0 || b0 == 127 || b0 == 10
                            || (b0 == 172 && b1 >= 16 && b1 <= 31)
                            || (b0 == 192 && b1 == 168)
                            || (b0 == 169 && b1 == 254)
                            || (b0 == 100 && b1 >= 64 && b1 <= 127)) {
                        return true;
                    }
                }
                if (b != null && b.length == 16) {
                    int b0 = Byte.toUnsignedInt(b[0]);
                    int b1 = Byte.toUnsignedInt(b[1]);
                    boolean allZeroPrefix = true;
                    for (int i = 0; i < 15; i++) {
                        if (b[i] != 0) {
                            allZeroPrefix = false;
                            break;
                        }
                    }
                    if (allZeroPrefix && (b[15] == 0 || b[15] == 1)) {
                        return true;
                    }
                    if ((b0 & 0xFE) == 0xFC || (b0 == 0xFE && (b1 & 0xC0) == 0x80)) {
                        return true;
                    }
                }
            }
        } catch (UnknownHostException ignored) {
            // Unresolvable host names are allowed through URI validation unless literal blocked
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

    private static String encodeBase62(long value, int minLength) {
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
}
