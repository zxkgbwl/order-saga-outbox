-- 订单表
CREATE TABLE orders (
    id          VARCHAR(36)   NOT NULL PRIMARY KEY,
    customer_id VARCHAR(64)   NOT NULL,
    sku         VARCHAR(64)   NOT NULL,
    quantity    INT           NOT NULL,
    amount      DECIMAL(12,2) NOT NULL,
    status      VARCHAR(16)   NOT NULL,
    created_at  DATETIME(3)   NOT NULL,
    updated_at  DATETIME(3)   NOT NULL,
    INDEX idx_status_created (status, created_at)   -- 超时取消扫描用
) ENGINE = InnoDB;

-- Outbox 表：与业务数据在同一事务内写入，由 relay 异步投递到 Kafka
CREATE TABLE outbox_event (
    id           BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id     VARCHAR(36)  NOT NULL,
    aggregate_id VARCHAR(36)  NOT NULL,
    type         VARCHAR(64)  NOT NULL,
    payload      TEXT         NOT NULL,
    status       VARCHAR(8)   NOT NULL,     -- NEW / SENT
    retry_count  INT          NOT NULL DEFAULT 0,
    created_at   DATETIME(3)  NOT NULL,
    sent_at      DATETIME(3)  NULL,
    UNIQUE KEY uk_event_id (event_id),
    INDEX idx_status_id (status, id)
) ENGINE = InnoDB;
