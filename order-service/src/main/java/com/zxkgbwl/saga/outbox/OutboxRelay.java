package com.zxkgbwl.saga.outbox;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import com.zxkgbwl.saga.common.EventEnvelope;
import com.zxkgbwl.saga.common.Topics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/**
 * Outbox relay：轮询 outbox 表，把 NEW 状态的事件投递到 Kafka。
 *
 * 语义是 at-least-once： could be more than once
 *  - Kafka 发送成功但事务提交前进程崩溃 -> 重启后会重发，因此消费端必须幂等（用 eventId 去重）。
 *  - 发送失败则保持 NEW 状态，下一轮重试；失败后立即 break，避免后面的事件越过它造成乱序。
 */
@Component
// 默认开启；测试中设 outbox.relay.enabled=false 时，整个 relay 不会创建
@ConditionalOnProperty(name = "outbox.relay.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository outboxRepository;
    private KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate tx;
    private final ObjectMapper objectMapper;
    private final int batchSize;
    private final long sendTimeoutMs;

    public OutboxRelay(OutboxRepository outboxRepository,
                       KafkaTemplate<String, String> kafkaTemplate,
                       TransactionTemplate tx,
                       ObjectMapper objectMapper,
                       @Value("${outbox.relay.batch-size:100}") int batchSize,
                       @Value("${outbox.relay.send-timeout-ms:5000}") long sendTimeoutMs) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.tx = tx;
        this.objectMapper = objectMapper;
        this.batchSize = batchSize;
        this.sendTimeoutMs = sendTimeoutMs;
    }

    @Scheduled(fixedDelayString = "${outbox.relay.fixed-delay-ms:200}")  //每隔200ms 检查数据库发送kafka
    public void poll() {
        try {
            relayOnce();

        } catch (Exception e) {
            log.error("outbox relay failed this time", e);
        }
    }

    /** 处理一批事件，返回成功投递的条数（便于测试断言）。 */
    public int relayOnce()  {
        Integer sent = tx.execute(status  -> {
            List<OutboxEvent> batch =outboxRepository.lockNextBatch(batchSize);
            int ok = 0;
            for (OutboxEvent event : batch) {
                try {
                    send(event);
                    event.markSent();;
                    ok++;
                }catch (Exception e) {
                    event.incrementRetry();;
                    log.warn("outbox event delivery failed eventId ={}, retyr = {}: {}",
                            event.getSentAt(), event.getRetryCount(), e.getMessage());
                    break; // 保序：这条没发出去，后面的也不发
                }
            }
            return ok;

        });

        return sent == null ? 0 : sent;
    }

    private void send (OutboxEvent event) throws Exception {
        EventEnvelope envelope = new EventEnvelope(
                event.getEventId(),
                event.getType(),
                event.getAggregateId(),
                event.getPayload(),
                event.getCreatedAt());
        String json = objectMapper.writeValueAsString(envelope);
        ProducerRecord<String, String> record = new ProducerRecord<>(Topics.ORDER_EVENTS, event.getAggregateId(), json);
        record.headers().add("eventId", event.getEventId().getBytes(StandardCharsets.UTF_8));

        // 同步等待 broker 确认(acks=all)，确认后才标记 SENT
        kafkaTemplate.send(record).get(sendTimeoutMs, TimeUnit.MILLISECONDS);
    }


}
