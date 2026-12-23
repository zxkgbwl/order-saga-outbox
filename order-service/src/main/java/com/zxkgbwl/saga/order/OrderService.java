package com.zxkgbwl.saga.order;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import com.zxkgbwl.saga.common.EventTypes;
import com.zxkgbwl.saga.common.OrderCreatedPayload;
import com.zxkgbwl.saga.outbox.OutboxEvent;
import com.zxkgbwl.saga.outbox.OutboxRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {
    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public OrderService(OrderRepository orderRepository, OutboxRepository outboxRepository, ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * 下单：订单与 outbox 事件在【同一个本地事务】里写入。
     * 要么都成功，要么都回滚——这就是 Outbox 模式解决"写库 + 发消息"原子性的核心。
     * 这里不直接调用 Kafka，事件由 OutboxRelay 异步投递。
     */
    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        Order order = orderRepository.save(
                Order.create(request.customerId(), request.sku(), request.quantity(), request.amount()));

        OrderCreatedPayload payload = new OrderCreatedPayload(
                order.getId(), order.getCustomerId(), order.getSku(), order.getQuantity(), order.getAmount());


        outboxRepository.save(
                OutboxEvent.of(order.getId(), EventTypes.ORDER_CREATED, toJson(payload)));
        return order;

    }

    @Transactional(readOnly = true)
    public Order getOrder(String id) {
        return orderRepository.findById(id)
                .orElseThrow(() -> new OrderNotFoundException(id));
    }

    private String toJson(Object o) {
        try {
            return  objectMapper.writeValueAsString(o);
        }catch(JacksonException e) {
            throw new IllegalStateException("Failed to serialize object to JSON: " + o, e);
        }
    }
}
