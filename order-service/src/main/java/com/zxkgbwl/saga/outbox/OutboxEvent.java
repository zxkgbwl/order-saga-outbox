package com.zxkgbwl.saga.outbox;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

/** Outbox 记录：和业务数据同事务落库，relay 异步投递，保证"写库 + 发消息"的原子性。 */
@Entity
@Table(name = "outbox_event")
public class OutboxEvent {
    public static final String NEW = "NEW";
    public static final String SENT = "SENT";

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false)
    private String eventId;

    @Column(name = "aggregate_id", nullable = false)
    private String aggregateId;

    @Column(nullable = false)
    private String type;

    @Column(nullable = false)
    private String payload;

    @Column(nullable = false)
    private String status;

    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "sent_at")
    private Instant sentAt;

    protected OutboxEvent() {
    }

    public static OutboxEvent of(String aggregateId, String type, String payload) {
        OutboxEvent e = new OutboxEvent();
        e.eventId = UUID.randomUUID().toString();
        e.aggregateId = aggregateId;
        e.type = type;
        e.payload = payload;
        e.status = NEW;
        e.createdAt = Instant.now();
        return e;
    }

    public void markSent() {
        this.status = SENT;
        this.sentAt = Instant.now();
    }

    public void incrementRetry() {
        this.retryCount++;
    }

    public Long getId() { return id; }
    public String getEventId() { return eventId; }
    public String getAggregateId() { return aggregateId; }
    public String getType() { return type; }
    public String getPayload() { return payload; }
    public String getStatus() { return status; }
    public int getRetryCount() { return retryCount; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getSentAt() { return sentAt; }

}
