package com.zxkgbwl.saga.common;

import java.math.BigDecimal;

/** InventoryReserved 事件载荷：携带支付服务扣款所需的全部信息，支付服务无需再回查订单。 */
public record InventoryReservedPayload(
        String orderId,
        String customerId,
        String sku,
        int quantity,
        BigDecimal amount
) {
}
