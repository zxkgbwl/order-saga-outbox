package com.zxkgbwl.saga.common;

import java.math.BigDecimal;

/** OrderCreated 事件载荷：库存服务据此预留库存，支付服务据此扣款。 */
public record OrderCreatedPayload(
        String orderId,
        String customerId,
        String sku,
        int quantity,
        BigDecimal amount
) {
}
