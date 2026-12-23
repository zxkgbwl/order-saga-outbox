package com.zxkgbwl.saga.payment;

import com.zxkgbwl.saga.common.*;
import com.zxkgbwl.saga.inbox.InboxRepository;
import com.zxkgbwl.saga.outbox.OutboxEvent;
import com.zxkgbwl.saga.outbox.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;


import java.math.BigDecimal;

/**
 * 支付服务的 Saga 参与者：库存预留成功后扣款。
 *
 * 和库存服务一样，一条消息的处理是【一个本地事务】：
 *   写 inbox 去重记录 + 写支付记录 + 写 outbox（结果事件），任何一步失败整体回滚、消息重试。
 *
 * 这里的"扣款"是模拟的：金额不超过额度就成功，否则失败。
 * 真实场景调用第三方支付网关时，必须带上订单号作为幂等键，
 * 并且不能把远程调用放在数据库事务里长时间持有连接。
 */
@Service
public class PaymentService {
    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final InboxRepository inboxRepository;
    private final PaymentRepository paymentRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final BigDecimal maxAmount;

    public PaymentService(InboxRepository inboxRepository,
                          PaymentRepository paymentRepository,
                          OutboxRepository outboxRepository,
                          ObjectMapper objectMapper,
                          @Value("${payment.max-amount:1000}") BigDecimal maxAmount) {
        this.inboxRepository = inboxRepository;
        this.paymentRepository = paymentRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
        this.maxAmount = maxAmount;
    }

    @Transactional
    public void handle(EventEnvelope event) {
        if (!EventTypes.INVENTORY_RESERVED.equals(event.type())) {
            return; //于支付无关的事件直接忽略
        }

        //第一道幂等，同一个eventid，只处理一次

        if (inboxRepository.insertIgnore(event.eventId(), event.type())== 0) {
            log.info("重复事件，已忽略 eventId={} type={}", event.eventId(), event.type());
            return;
        }

        InventoryReservedPayload order = fromJson(event.payload(), InventoryReservedPayload.class);

        //第二道幂等， 同一订单已经有支付结果，不在重复扣款（防止不同的ventId的重复触发）
        if (paymentRepository.existsById(order.orderId())) {
            log.info("订单已有支付记录，跳过 orderId={}", order.orderId());
            return;
        }

        if (order.amount().compareTo(maxAmount) > 0) {
            String reason = "金额超出额度" + maxAmount;
            paymentRepository.save(Payment.failed(
                    order.orderId(), order.customerId(), order.amount(), reason));

            publish(order.orderId(), EventTypes.PAYMENT_FAILED,
                    new ReasonPayload(order.orderId(), reason));
            log.info("支付失败 orderId={} amount={}", order.orderId(), order.amount());

        } else {
            paymentRepository.save(Payment.succeeded(
                    order.orderId(), order.customerId(), order.amount()));
            publish(order.orderId(), EventTypes.PAYMENT_COMPLETED,
                    new PaymentCompletedPayload(order.orderId(), order.amount()));
            log.info("支付成功 orderId={} amount={}", order.orderId(), order.amount());
        }


    }


    private void publish(String orderId, String type, Object payload) {
        outboxRepository.save(OutboxEvent.of(orderId, type, toJson(payload)));
    }

    private String toJson(Object o) {
        try {
            return objectMapper.writeValueAsString(o);
        } catch (JacksonException e) {
            throw new IllegalStateException("事件载荷序列化失败", e);
        }
    }

    private <T> T fromJson(String json, Class<T> type) {
        try {
            return objectMapper.readValue(json, type);
        } catch (JacksonException e) {
            throw new IllegalArgumentException("事件载荷解析失败: " + type.getSimpleName(), e);
        }
    }
}
