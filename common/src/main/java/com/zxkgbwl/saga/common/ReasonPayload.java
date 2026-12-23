package com.zxkgbwl.saga.common;

/** 通用的"订单 + 原因"载荷，用于 InventoryRejected / InventoryReleased / PaymentFailed 等失败或补偿事件。*/
public record ReasonPayload(String orderId, String reason) {
}
