package com.zxkgbwl.saga.inventory;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import com.zxkgbwl.saga.common.EventEnvelope;
import com.zxkgbwl.saga.common.Topics;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
/**
 * 监听订单事件（OrderCreated / OrderCancelled）和支付事件（PaymentFailed）。
 * 处理抛异常时，由 KafkaErrorConfig 里的错误处理器负责重试，重试耗尽后转入死信主题。
 */
@Component
public class InventoryEventListener {
    private final InventoryService inventoryService;
    private final ObjectMapper objectMapper;

    public InventoryEventListener(InventoryService inventoryService, ObjectMapper objectMapper) {
        this.inventoryService = inventoryService;
        this.objectMapper = objectMapper;
    }


    @KafkaListener(topics = {Topics.ORDER_EVENTS, Topics.PAYMENT_EVENTS})
    public void onMessage(String json) {
        EventEnvelope event = objectMapper.readValue(json,  EventEnvelope.class);
        inventoryService.handle(event);
    }
}
