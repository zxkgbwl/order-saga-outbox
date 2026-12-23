package com.zxkgbwl.saga.inbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/** 已处理事件的登记记录，event_id 主键即去重依据。写入统一走 InboxRepository.insertIgnore。 */
@Entity
@Table(name = "inbox_event")
public class InboxEvent {

    @Id
    @Column(name = "event_id")
    private String eventId;

    @Column(nullable = false)
    private String type;

    @Column(name = "received_at", nullable = false)
    private Instant receivedAt;

    protected InboxEvent() {
    }

    public String getEventId() { return eventId; }
    public String getType() { return type; }
    public Instant getReceivedAt() { return receivedAt; }

}
