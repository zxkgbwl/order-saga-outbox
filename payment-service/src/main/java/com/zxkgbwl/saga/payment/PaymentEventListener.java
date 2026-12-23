package com.zxkgbwl.saga.payment;

import com.zxkgbwl.saga.common.EventEnvelope;
import com.zxkgbwl.saga.common.Topics;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;
/**
 * 监听库存事件（InventoryReserved）。
 * 处理抛异常时，由 KafkaErrorConfig 里的错误处理器负责重试，重试耗尽后转入死信主题。
 */
@Component
public class PaymentEventListener {
    private final PaymentService paymentService;
    private final ObjectMapper objectMapper;

    public PaymentEventListener(PaymentService paymentService, ObjectMapper objectMapper) {
        this.paymentService = paymentService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = Topics.INVENTORY_EVENTS)
    public void onMessage(String json) {
        EventEnvelope event = objectMapper.readValue(json, EventEnvelope.class);
        paymentService.handle(event);
    }
}
