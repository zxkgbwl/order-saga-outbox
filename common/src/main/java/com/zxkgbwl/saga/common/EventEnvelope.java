package com.zxkgbwl.saga.common;


import java.time.Instant;

/**
 * 所有服务间事件的统一信封。
 *
 * @param eventId     全局唯一事件 ID，消费端用它做幂等去重
 * @param type        事件类型，见 {@link EventTypes}
 * @param aggregateId 聚合根 ID（这里是订单号），同时作为 Kafka 分区键，保证同一订单事件有序
 * @param payload     业务载荷（JSON 字符串）
 * @param occurredAt  事件产生时间
 */
public record EventEnvelope(
    String eventId,
    String type,
    String aggregateId,
    String payload,
    Instant occurredAt
) {
}
