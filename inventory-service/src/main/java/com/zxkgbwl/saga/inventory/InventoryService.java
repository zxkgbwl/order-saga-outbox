package com.zxkgbwl.saga.inventory;


import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import com.zxkgbwl.saga.common.*;
import com.zxkgbwl.saga.inbox.InboxRepository;
import com.zxkgbwl.saga.outbox.OutboxEvent;
import com.zxkgbwl.saga.outbox.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 库存服务的 Saga 参与者。
 *
 * 一条消息的处理是【一个本地事务】，里面同时包含三件事：
 *   1. 写 inbox 去重记录
 *   2. 改库存 / 预留记录
 *   3. 写 outbox（要发布的结果事件）
 * 任何一步失败整体回滚，消息会被重试；重复投递则被 inbox 拦住。
 */
@Service
public class InventoryService {
    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final InboxRepository inboxRepository;
    private final StockRepository stockRepository;
    private final ReservationRepository reservationRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper  objectMapper;

    public InventoryService(InboxRepository inboxRepository,
                            StockRepository stockRepository,
                            ReservationRepository reservationRepository,
                            OutboxRepository outboxRepository,
                            ObjectMapper objectMapper) {
        this.inboxRepository = inboxRepository;
        this.stockRepository = stockRepository;
        this.reservationRepository = reservationRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void handle(EventEnvelope envelope) {
        if (!supports(envelope.type())) {
            return; //// 与库存无关的事件直接忽略，也不占用 inbox
        }

        // 幂等：同一个 eventId 只处理一次。并发的重复消息会在这条 INSERT 上等锁，
        // 等第一个事务提交后返回 0，从而安全跳过。
        if (inboxRepository.insertIgnore(envelope.eventId(), envelope.type()) == 0) {
            log.info("重复事件，已忽略 eventId={} type={}", envelope.eventId(), envelope.type());
            return;
        }
        switch (envelope.type()) {
            case EventTypes.ORDER_CREATED -> reserve(envelope);
            case EventTypes.PAYMENT_FAILED -> release(envelope.aggregateId(), "支付失败");
            case EventTypes.ORDER_CANCELLED -> release(envelope.aggregateId(), "订单取消");
            default -> {}
        }
    }

    private boolean supports(String type) {
        return EventTypes.ORDER_CREATED.equals(type)
                || EventTypes.PAYMENT_FAILED.equals(type)
                || EventTypes.ORDER_CANCELLED.equals(type);
    }

    /** 正向步骤：预留库存。 */
    private void reserve(EventEnvelope envelope) {
        OrderCreatedPayload order = fromJson(envelope.payload(), OrderCreatedPayload.class);

        //幂等， 业务层的第二道幂等保护：同一订单已经有预留记录就不再处理
        if (reservationRepository.existsById(order.orderId())) {
            return;
        }

        if (stockRepository.tryDeduct(order.sku(), order.quantity())== 1) {
            // 成功扣库存，写预留记录并发布结果事件
            reservationRepository.save(
                    Reservation.reserved(order.orderId(), order.sku(), order.quantity()));
            publish(order.orderId(), EventTypes.INVENTORY_RESERVED,
                    new InventoryReservedPayload(order.orderId(), order.customerId(),
                            order.sku(), order.quantity(), order.amount()));
            log.info("库存预留成功 orderId={} sku={} qty={}",
                    order.orderId(), order.sku(), order.quantity());
        } else {
            //库存不足，发布库存不足事件
            publish(order.orderId(), EventTypes.INVENTORY_REJECTED,
                    new ReasonPayload(order.orderId(), "库存不足或商品不存在"));
            log.info("库存预留被拒绝 orderId={} sku={} qty={}",
                    order.orderId(), order.sku(), order.quantity());
        }
    }


    /**
     * 补偿步骤：释放已预留的库存。
     * 没有预留记录（比如库存当初就被拒绝了）或已经释放过，都是空操作。
     */

    private void release(String orderId, String reason) {
        reservationRepository.lockReadByOrderId(orderId).ifPresent(reservation -> {
            if (reservation.release()) {
                stockRepository.add(reservation.getSku(), reservation.getQuantity());
                publish(orderId, EventTypes.INVENTORY_RELEASED, new ReasonPayload(orderId, reason));
                log.info("库存已释放 orderId={} reason={}", orderId, reason);
            }

        });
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

