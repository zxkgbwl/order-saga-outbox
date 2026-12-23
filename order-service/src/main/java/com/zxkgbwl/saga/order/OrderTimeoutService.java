package com.zxkgbwl.saga.order;


import com.zxkgbwl.saga.common.EventTypes;
import com.zxkgbwl.saga.common.ReasonPayload;
import com.zxkgbwl.saga.outbox.OutboxEvent;
import com.zxkgbwl.saga.outbox.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;

/**
 * 超时取消：订单长时间停在 PENDING（比如下游服务挂了、消息一直没有结果），自动取消并发布 OrderCancelled，
 * 让库存服务释放已预留的库存。这是 Saga 的兜底，保证每个订单最终都会走到终态。
 */
@Service
public class OrderTimeoutService {
    private static final Logger log = LoggerFactory.getLogger(OrderTimeoutService.class);

    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final long pendingSeconds;
    private final int batchSize;

    public OrderTimeoutService(OrderRepository orderRepository,
                               OutboxRepository outboxRepository,
                               ObjectMapper objectMapper,
                               @Value("${order.timeout.pending-seconds:60}") long pendingSeconds,
                               @Value("${order.timeout.batch-size:100}") int batchSize) {
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
        this.pendingSeconds = pendingSeconds;
        this.batchSize = batchSize;
    }

    /** 取消一批超时订单，返回本次实际取消的数量。 */
    @Transactional
    public int cancelExpired() {
        Instant cutoff = Instant.now().minusSeconds(pendingSeconds);
        List<Order> expired = orderRepository.lockReadExpiredPending( cutoff, batchSize);
        int cancelled = 0;
        for (Order order : expired) {
            if (order.transitionTo(OrderStatus.CANCELLED)) {
                outboxRepository.save(OutboxEvent.of(order.getId(), EventTypes.ORDER_CANCELLED,
                        toJson(new ReasonPayload(order.getId(), "支付超时"))));
                cancelled++;
            }
        }
        if(cancelled > 0) {
            log.info("超时取消订单 {} 个", cancelled);
        }
        return cancelled;
    }

    private String toJson(Object o) {
        try {
            return objectMapper.writeValueAsString(o);
        } catch (JacksonException e) {
            throw new IllegalStateException("事件载荷序列化失败", e);
        }
    }
}
