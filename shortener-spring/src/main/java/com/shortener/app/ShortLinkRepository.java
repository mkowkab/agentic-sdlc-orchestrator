package com.shortener.app;

import org.springframework.data.jpa.repository.JpaRepository;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface ShortLinkRepository extends JpaRepository<ShortLinkEntity, Long> {
    Optional<ShortLinkEntity> findByCode(String code);
    Optional<ShortLinkEntity> findFirstByLongUrlOrderByCreatedAtDesc(String longUrl);
    List<ShortLinkEntity> findByExpiresAtBeforeAndExpiredArchiveFlagFalse(Instant cutoff);
}
