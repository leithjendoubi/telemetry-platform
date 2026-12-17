package com.telemetry.alerting.adapters.out.persistence;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

interface AlertJpaRepository extends JpaRepository<AlertEntity, UUID> {

    Optional<AlertEntity> findByEpisodeId(UUID episodeId);

    List<AlertEntity> findByInstanceIdAndStateIn(String instanceId, Collection<String> states);

    @Query("select a.id from AlertEntity a where a.state in :states and a.lastRecordAt < :before"
            + " order by a.lastRecordAt")
    List<UUID> findStale(Collection<String> states, Instant before, Limit limit);
}
