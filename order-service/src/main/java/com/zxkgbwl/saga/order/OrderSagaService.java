package com.zxkgbwl.saga.order;

import com.zxkgbwl.saga.common.EventEnvelope;
import com.zxkgbwl.saga.common.EventTypes;
import com.zxkgbwl.saga.common.ReasonPayload;
import com.zxkgbwl.saga.inbox.InboxRepository;
import com.zxkgbwl.saga.outbox.OutboxEvent;
import com.zxkgbwl.saga.outbox.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * 订单服务在 Saga 里的"收尾"一侧：根据支付/库存的结果，把订单推进到终态。
 *
 *   PaymentCompleted -> CONFIRMED
 *   PaymentFailed / InventoryRejected -> CANCELLED，并发布 OrderCancelled
 *
 * 一条消息的处理是一个本地事务：写 inbox 去重记录 + 改订单状态 + 写 outbox，要么全成功要么全回滚。
 */
@Service
public class OrderSagaService {
    private static final Logger log = LoggerFactory.getLogger(OrderSagaService.class);

    private final InboxRepository inboxRepository;
    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public OrderSagaService(InboxRepository inboxRepository,
                            OrderRepository orderRepository,
                            OutboxRepository outboxRepository,
                            ObjectMapper objectMapper) {
        this.inboxRepository = inboxRepository;
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void handle(EventEnvelope event) {
        if (!supports(event.type())) {
            return;
        }

        //第一道幂等， 同一个eventIde只处理一次
        if (inboxRepository.insertIgnore(event.eventId(), event.type()) == 0) {
            log.info("重复投递，忽略 eventId={}", event.eventId());
            return;
        }
        String orderId = event.aggregateId();
        switch(event.type()) {
            case EventTypes.PAYMENT_COMPLETED -> confirm(orderId);
            case EventTypes.PAYMENT_FAILED, EventTypes.INVENTORY_REJECTED -> cancel(orderId, reasonOf(event));
            default -> {}
        }
    }

    private void confirm(String orderId) {
        Order order = orderRepository.lockReadById(orderId).orElse(null);
        if (order == null) {
            log.warn("收到支付成功，但订单不存在 orderId={}", orderId);
            return;
        }
        if (order.transitionTo(OrderStatus.CONFIRMED)) {
            log.info("订单已确认 orderId={}", orderId);
        } else {
            // 典型场景：订单已被超时取消，但支付随后才成功。钱已经扣了，订单却是取消状态，
            // 真实系统需要在这里触发退款补偿，目前只记录告警。
            log.warn("订单已是终态 {}，忽略支付成功事件 orderId={}（如为 CANCELLED，需要退款补偿）",
                    order.getStatus(), orderId);
        }

        }


    private void cancel(String orderId, String reason) {
        Order order = orderRepository.lockReadById(orderId).orElse(null);
        if (order == null) {
            log.warn("收到失败事件，但订单不存在 orderId={}", orderId);
            return;
        }

        // 只有状态真的发生了变化才发布 OrderCancelled，重复/迟到的失败事件不会产生新事件
        if (order.transitionTo(OrderStatus.CANCELLED)) {
            outboxRepository.save(OutboxEvent.of(orderId, EventTypes.ORDER_CANCELLED,
                    toJson(new ReasonPayload(orderId, reason))));
            log.info("订单已取消 orderId={} reason={}", orderId, reason);
        }
    }

    private boolean supports(String type) {
        return EventTypes.PAYMENT_COMPLETED.equals(type)
                || EventTypes.PAYMENT_FAILED.equals(type)
                || EventTypes.INVENTORY_REJECTED.equals(type);
    }



    private String reasonOf(EventEnvelope event) {
        try {
            return objectMapper.readValue(event.payload(), ReasonPayload.class).reason();
        } catch (JacksonException e) {
            throw new IllegalArgumentException("事件载荷解析失败: ReasonPayload", e);
        }
    }

    private String toJson(Object o) {
        try {
            return objectMapper.writeValueAsString(o);
        } catch (JacksonException e) {
            throw new IllegalStateException("事件载荷序列化失败", e);
        }
    }


}
