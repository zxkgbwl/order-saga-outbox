package com.zxkgbwl.saga.order;

import com.zxkgbwl.saga.common.EventEnvelope;
import com.zxkgbwl.saga.common.Topics;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * 监听库存事件（InventoryRejected）和支付事件（PaymentCompleted / PaymentFailed）。
 * 处理抛异常时，由 KafkaErrorConfig 里的错误处理器负责重试，重试耗尽后转入死信主题。
 */
@Component
public class OrderEventListener {

    private final OrderSagaService orderSagaService;
    private final ObjectMapper objectMapper;

    public OrderEventListener(OrderSagaService orderSagaService, ObjectMapper objectMapper) {
        this.orderSagaService = orderSagaService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = {Topics.INVENTORY_EVENTS, Topics.PAYMENT_EVENTS})
    public void onMessage(String json) {
        EventEnvelope event = objectMapper.readValue(json, EventEnvelope.class);
        orderSagaService.handle(event);
    }
}
