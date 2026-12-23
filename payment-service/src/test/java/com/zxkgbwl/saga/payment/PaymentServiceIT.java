package com.zxkgbwl.saga.payment;

import com.zxkgbwl.saga.common.EventEnvelope;
import com.zxkgbwl.saga.common.EventTypes;
import com.zxkgbwl.saga.common.InventoryReservedPayload;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 只测支付服务自身的事务与幂等逻辑：真实 MySQL（Testcontainers），不连 Kafka。
 * 监听器和 outbox relay 在测试里都关闭，直接调用 PaymentService.handle 模拟"收到消息"。
 */
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "outbox.relay.enabled=false"
})
@Testcontainers
class PaymentServiceIT {

    @Container
    @ServiceConnection
    static MySQLContainer mysql = new MySQLContainer("mysql:8.4");

    @Autowired
    PaymentService service;
    @Autowired
    ObjectMapper objectMapper;
    @Autowired
    JdbcTemplate jdbc;

    @Test
    void 额度内支付成功_产生一条PaymentCompleted() {
        String orderId = uuid();

        service.handle(reserved(uuid(), orderId, "99.90"));

        assertThat(paymentStatus(orderId)).isEqualTo("SUCCEEDED");
        assertThat(outboxCount(orderId, EventTypes.PAYMENT_COMPLETED)).isEqualTo(1);
        assertThat(outboxCount(orderId, EventTypes.PAYMENT_FAILED)).isZero();
    }

    @Test
    void 金额超出额度_支付失败_产生PaymentFailed() {
        String orderId = uuid();

        service.handle(reserved(uuid(), orderId, "5000.00")); // 额度 1000

        assertThat(paymentStatus(orderId)).isEqualTo("FAILED");
        assertThat(outboxCount(orderId, EventTypes.PAYMENT_FAILED)).isEqualTo(1);
        assertThat(outboxCount(orderId, EventTypes.PAYMENT_COMPLETED)).isZero();
    }

    @Test
    void 重复投递同一事件_只扣一次款_只产生一条结果事件() {
        String orderId = uuid();
        EventEnvelope event = reserved(uuid(), orderId, "10.00");

        service.handle(event);
        service.handle(event); // 模拟 Kafka 重复投递（同一个 eventId）

        assertThat(paymentCount(orderId)).isEqualTo(1);
        assertThat(outboxCount(orderId, EventTypes.PAYMENT_COMPLETED)).isEqualTo(1);
    }

    @Test
    void 同一订单收到不同eventId的重复触发_也只扣一次款() {
        String orderId = uuid();

        service.handle(reserved(uuid(), orderId, "10.00"));
        service.handle(reserved(uuid(), orderId, "10.00")); // 不同 eventId，inbox 拦不住，靠支付记录主键

        assertThat(paymentCount(orderId)).isEqualTo(1);
        assertThat(outboxCount(orderId, EventTypes.PAYMENT_COMPLETED)).isEqualTo(1);
    }

    @Test
    void 与支付无关的事件被忽略() {
        String orderId = uuid();

        service.handle(new EventEnvelope(uuid(), EventTypes.INVENTORY_REJECTED, orderId,
                "{}", Instant.now()));

        assertThat(paymentCount(orderId)).isZero();
    }

    // ---------- 辅助方法 ----------

    private EventEnvelope reserved(String eventId, String orderId, String amount) {
        InventoryReservedPayload payload =
                new InventoryReservedPayload(orderId, "c1", "s1", 1, new BigDecimal(amount));
        return new EventEnvelope(eventId, EventTypes.INVENTORY_RESERVED, orderId,
                objectMapper.writeValueAsString(payload), Instant.now());
    }

    private String paymentStatus(String orderId) {
        return jdbc.queryForObject("SELECT status FROM payment WHERE order_id = ?",
                String.class, orderId);
    }

    private int paymentCount(String orderId) {
        Integer v = jdbc.queryForObject("SELECT COUNT(*) FROM payment WHERE order_id = ?",
                Integer.class, orderId);
        return v == null ? 0 : v;
    }

    private int outboxCount(String orderId, String type) {
        Integer v = jdbc.queryForObject(
                "SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ? AND type = ?",
                Integer.class, orderId, type);
        return v == null ? 0 : v;
    }

    private static String uuid() {
        return UUID.randomUUID().toString();
    }
}
