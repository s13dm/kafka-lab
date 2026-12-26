package com.example.kafkalab.scenario;

import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {
    java.util.List<OutboxEvent> findTop50BySentFalseOrderByIdAsc();
}
