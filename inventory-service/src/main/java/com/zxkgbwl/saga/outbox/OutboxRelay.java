package com.zxkgbwl.saga.outbox;

import com.zxkgbwl.saga.common.EventEnvelope;
import tools.jackson.databind.ObjectMapper;
import com.zxkgbwl.saga.common.EventEnvelope;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Outbox relay（at-least-once）：轮询 NEW 事件投递到本服务拥有的主题。
 * 与 order-service 的区别：目标主题通过 outbox.relay.topic 配置，
 * 并可用 outbox.relay.enabled=false 关闭（集成测试里不连 Kafka 时用）。
 */
@Component
@ConditionalOnProperty(name = "outbox.relay.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate tx;
    private final ObjectMapper objectMapper;
    private final String topic;
    private final int batchSize;
    private final long sendTimeoutMs;

    public OutboxRelay(OutboxRepository outboxRepository,
                       KafkaTemplate<String, String> kafkaTemplate,
                       TransactionTemplate tx,
                       ObjectMapper objectMapper,
                       @Value("${outbox.relay.topic}") String topic,
                       @Value("${outbox.relay.batch-size:100}") int batchSize,
                       @Value("${outbox.relay.send-timeout-ms:5000}") long sendTimeoutMs) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.tx = tx;
        this.objectMapper = objectMapper;
        this.topic = topic;
        this.batchSize = batchSize;
        this.sendTimeoutMs = sendTimeoutMs;
    }

    @Scheduled(fixedDelayString = "${outbox.relay.interval-ms:200}")
    public void poll() {
        try {
            relayOnce();
        } catch (Exception e) {
            log.error("outbox relay 本轮执行失败", e);
        }
    }

    public int relayOnce() {
        Integer sent = tx.execute(status -> {
            List<OutboxEvent> batch = outboxRepository.lockNextBatch(batchSize);
            int ok = 0;
            for (OutboxEvent event : batch) {
                try {
                    send(event);
                    event.markSent();
                    ok++;
                } catch (Exception e) {
                    event.incrementRetry();
                    log.warn("outbox 事件投递失败 eventId={} retry={}: {}",
                            event.getEventId(), event.getRetryCount(), e.toString());
                    break; // 保序：这条没发出去，后面的也不发
                }
            }
            return ok;
        });
        return sent == null ? 0 : sent;
    }

    private void send(OutboxEvent event) throws Exception {
        EventEnvelope envelope = new EventEnvelope(
                event.getEventId(), event.getType(), event.getAggregateId(),
                event.getPayload(), event.getCreatedAt());
        String json = objectMapper.writeValueAsString(envelope);

        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, event.getAggregateId(), json);
        record.headers().add("eventId", event.getEventId().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).get(sendTimeoutMs, TimeUnit.MILLISECONDS);
    }
}
