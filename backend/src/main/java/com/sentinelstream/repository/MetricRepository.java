package com.sentinelstream.repository;

import com.sentinelstream.domain.Metric;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;

@Repository
public interface MetricRepository extends JpaRepository<Metric, Long> {
    List<Metric> findByServiceAndMetricNameAndTimestampBetween(
            String service, String metricName, Instant startTime, Instant endTime);
}
