package com.example.kafkalab.scenario;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** 멱등 컨슈머: "컨슈머명:eventId" 를 기록해 같은 이벤트를 두 번 처리하지 않는다 */
@Entity
@Table(name = "shop_processed_event")
public class ProcessedEvent {
    @Id private String id;

    protected ProcessedEvent() {}

    public ProcessedEvent(String id) {
        this.id = id;
    }

    public String getId() { return id; }
}
