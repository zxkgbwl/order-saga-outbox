package com.zxkgbwl.saga.order;

import com.zxkgbwl.saga.common.EventEnvelope;
import com.zxkgbwl.saga.common.EventTypes;
import com.zxkgbwl.saga.common.PaymentCompletedPayload;
import com.zxkgbwl.saga.common.ReasonPayload;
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
 * 订单服务的 Saga 收尾逻辑：真实 MySQL（Testcontainers），不连 Kafka。
 * 监听器、outbox relay、超时调度在测试里都关闭，直接调用 service 方法。
 */
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "outbox.relay.enabled=false",
        "order.timeout.enabled=false"
})
@Testcontainers
class OrderSagaIT {

    @Container
    @ServiceConnection
    static MySQLContainer mysql = new MySQLContainer("mysql:8.4");

    @Autowired
    OrderService orderService;
    @Autowired
    OrderSagaService sagaService;
    @Autowired
    OrderTimeoutService timeoutService;
    @Autowired
    ObjectMapper objectMapper;
    @Autowired
    JdbcTemplate jdbc;

    @Test
    void 支付成功_订单确认_重复投递无副作用() {
        String orderId = newOrder();
        EventEnvelope event = paymentCompleted(uuid(), orderId);

        sagaService.handle(event);
        sagaService.handle(event); // 模拟 Kafka 重复投递

        assertThat(status(orderId)).isEqualTo("CONFIRMED");
        assertThat(outboxCount(orderId, EventTypes.ORDER_CANCELLED)).isZero();
    }

    @Test
    void 支付失败_订单取消_只产生一条OrderCancelled() {
        String orderId = newOrder();

        sagaService.handle(reasonEvent(uuid(), EventTypes.PAYMENT_FAILED, orderId, "金额超出额度"));
        // 另一个 eventId 的重复失败事件：订单已是终态，不应再产生新事件
        sagaService.handle(reasonEvent(uuid(), EventTypes.PAYMENT_FAILED, orderId, "金额超出额度"));

        assertThat(status(orderId)).isEqualTo("CANCELLED");
        assertThat(outboxCount(orderId, EventTypes.ORDER_CANCELLED)).isEqualTo(1);
    }

    @Test
    void 库存被拒绝_订单取消() {
        String orderId = newOrder();

        sagaService.handle(reasonEvent(uuid(), EventTypes.INVENTORY_REJECTED, orderId, "库存不足"));

        assertThat(status(orderId)).isEqualTo("CANCELLED");
        assertThat(outboxCount(orderId, EventTypes.ORDER_CANCELLED)).isEqualTo(1);
    }

    @Test
    void 订单已取消后才收到支付成功_状态保持取消() {
        String orderId = newOrder();
        sagaService.handle(reasonEvent(uuid(), EventTypes.INVENTORY_REJECTED, orderId, "库存不足"));

        sagaService.handle(paymentCompleted(uuid(), orderId));

        assertThat(status(orderId)).isEqualTo("CANCELLED"); // 终态不可再变
    }

    @Test
    void 超时未支付的订单被取消_重复扫描不重复发事件() {
        String orderId = newOrder();
        makeOld(orderId);

        assertThat(timeoutService.cancelExpired()).isGreaterThanOrEqualTo(1);
        assertThat(timeoutService.cancelExpired()).isZero(); // 再扫一遍：已是终态，不再处理

        assertThat(status(orderId)).isEqualTo("CANCELLED");
        assertThat(outboxCount(orderId, EventTypes.ORDER_CANCELLED)).isEqualTo(1);
    }

    @Test
    void 超时扫描不影响已确认的订单() {
        String orderId = newOrder();
        makeOld(orderId);
        sagaService.handle(paymentCompleted(uuid(), orderId));

        timeoutService.cancelExpired();

        assertThat(status(orderId)).isEqualTo("CONFIRMED");
    }

    // ---------- 辅助方法 ----------

    private String newOrder() {
        return orderService.createOrder(
                new CreateOrderRequest("c1", "s1", 1, new BigDecimal("9.90"))).getId();
    }

    /** 把订单的创建时间往前挪 10 分钟，在数据库里做相对偏移，避免时区换算的问题。 */
    private void makeOld(String orderId) {
        jdbc.update("UPDATE orders SET created_at = DATE_SUB(created_at, INTERVAL 10 MINUTE) WHERE id = ?",
                orderId);
    }

    private EventEnvelope paymentCompleted(String eventId, String orderId) {
        return new EventEnvelope(eventId, EventTypes.PAYMENT_COMPLETED, orderId,
                objectMapper.writeValueAsString(new PaymentCompletedPayload(orderId, new BigDecimal("9.90"))),
                Instant.now());
    }

    private EventEnvelope reasonEvent(String eventId, String type, String orderId, String reason) {
        return new EventEnvelope(eventId, type, orderId,
                objectMapper.writeValueAsString(new ReasonPayload(orderId, reason)), Instant.now());
    }

    private String status(String orderId) {
        return jdbc.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId);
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
