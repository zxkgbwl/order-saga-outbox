package com.zxkgbwl.saga.common;

import java.math.BigDecimal;

/** PaymentCompleted 事件载荷：订单服务据此把订单置为 CONFIRMED。 */
public record PaymentCompletedPayload(String orderId, BigDecimal amount) {
}
