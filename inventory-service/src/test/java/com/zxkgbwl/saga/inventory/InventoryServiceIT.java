package com.zxkgbwl.saga.inventory;

import com.zxkgbwl.saga.common.EventEnvelope;
import com.zxkgbwl.saga.common.EventTypes;
import com.zxkgbwl.saga.common.OrderCreatedPayload;
import tools.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 只测库存服务自身的事务与幂等逻辑：真实 MySQL（Testcontainers），不连 Kafka。
 * 监听器和 outbox relay 在测试里都关闭，直接调用 InventoryService.handle 模拟"收到消息"。
 */
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "outbox.relay.enabled=false"
})
@Testcontainers
class InventoryServiceIT {

    @Container
    @ServiceConnection
    static MySQLContainer mysql = new MySQLContainer("mysql:8.4");

    @Autowired
    InventoryService service;
    @Autowired
    ObjectMapper objectMapper;
    @Autowired
    JdbcTemplate jdbc;

    @Test
    void 重复投递同一事件_只扣一次库存_只产生一条结果事件() throws Exception {
        String orderId = uuid();
        int before = stock("s1");
        EventEnvelope event = orderCreated(uuid(), orderId, "s1", 2);

        service.handle(event);
        service.handle(event); // 模拟 Kafka 重复投递（同一个 eventId）

        assertThat(stock("s1")).isEqualTo(before - 2);
        assertThat(outboxCount(orderId, EventTypes.INVENTORY_RESERVED)).isEqualTo(1);
    }

    @Test
    void 库存不足_被拒绝且库存不变() throws Exception {
        String orderId = uuid();
        int before = stock("scarce");

        service.handle(orderCreated(uuid(), orderId, "scarce", 2)); // 只有 1 件，要 2 件

        assertThat(stock("scarce")).isEqualTo(before);
        assertThat(outboxCount(orderId, EventTypes.INVENTORY_REJECTED)).isEqualTo(1);
        assertThat(outboxCount(orderId, EventTypes.INVENTORY_RESERVED)).isZero();
    }

    @Test
    void 支付失败和订单取消都触发释放_库存只回补一次() throws Exception {
        String orderId = uuid();
        int before = stock("s1");
        service.handle(orderCreated(uuid(), orderId, "s1", 3));
        assertThat(stock("s1")).isEqualTo(before - 3);

        // 两个不同的事件（不同 eventId）都要求释放同一个订单的库存
        service.handle(simple(uuid(), EventTypes.PAYMENT_FAILED, orderId));
        service.handle(simple(uuid(), EventTypes.ORDER_CANCELLED, orderId));

        assertThat(stock("s1")).isEqualTo(before);
        assertThat(outboxCount(orderId, EventTypes.INVENTORY_RELEASED)).isEqualTo(1);
    }

    @Test
    void 没有预留记录时收到取消_是空操作() throws Exception {
        String orderId = uuid();
        int before = stock("s1");

        service.handle(simple(uuid(), EventTypes.ORDER_CANCELLED, orderId));

        assertThat(stock("s1")).isEqualTo(before);
        assertThat(outboxCount(orderId, EventTypes.INVENTORY_RELEASED)).isZero();
    }

    // ---------- 辅助方法 ----------

    private EventEnvelope orderCreated(String eventId, String orderId, String sku, int qty) throws Exception {
        OrderCreatedPayload payload =
                new OrderCreatedPayload(orderId, "c1", sku, qty, new BigDecimal("9.90"));
        return new EventEnvelope(eventId, EventTypes.ORDER_CREATED, orderId,
                objectMapper.writeValueAsString(payload), Instant.now());
    }

    private EventEnvelope simple(String eventId, String type, String orderId) {
        return new EventEnvelope(eventId, type, orderId, "{}", Instant.now());
    }

    private int stock(String sku) {
        Integer v = jdbc.queryForObject("SELECT available FROM stock WHERE sku = ?", Integer.class, sku);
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
