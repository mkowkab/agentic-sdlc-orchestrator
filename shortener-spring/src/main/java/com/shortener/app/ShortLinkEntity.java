package com.shortener.app;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "short_links", indexes = {
        @Index(name = "idx_short_code", columnList = "code", unique = true),
        @Index(name = "idx_long_url", columnList = "longUrl")
})
public class ShortLinkEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, length = 32)
    private String code;

    @Column(nullable = false, length = 2048)
    private String longUrl;

    @Column(nullable = false)
    private Instant createdAt;

    private Instant expiresAt;

    @Column(nullable = false)
    private long totalClicks;

    @Column(nullable = false)
    private boolean expiredArchiveFlag;

    protected ShortLinkEntity() {}

    public ShortLinkEntity(String code, String longUrl, Instant createdAt, Instant expiresAt) {
        this.code = code;
        this.longUrl = longUrl;
        this.createdAt = createdAt;
        this.expiresAt = expiresAt;
        this.totalClicks = 0L;
        this.expiredArchiveFlag = false;
    }

    public Long getId() { return id; }
    public String getCode() { return code; }
    public String getLongUrl() { return longUrl; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getExpiresAt() { return expiresAt; }
    public void setExpiresAt(Instant expiresAt) { this.expiresAt = expiresAt; }
    public long getTotalClicks() { return totalClicks; }
    public void incrementClicks() { this.totalClicks++; }
    public boolean isExpiredArchiveFlag() { return expiredArchiveFlag; }
    public void setExpiredArchiveFlag(boolean expiredArchiveFlag) { this.expiredArchiveFlag = expiredArchiveFlag; }
}
