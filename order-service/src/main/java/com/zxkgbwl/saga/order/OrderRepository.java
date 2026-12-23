package com.zxkgbwl.saga.order;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface OrderRepository extends JpaRepository<Order, String> {
    /**
     * 加行锁读取订单。支付结果事件和超时扫描可能同时要改同一个订单的状态，
     * 加锁后后到的一方会等先到的一方提交，再看到终态而直接跳过。
     * （Order 是 HQL 关键字，这里用原生 SQL 避免歧义。）
     */

    @Query(value = "SELECT * FROM orders WHERE id = :id FOR UPDATE", nativeQuery = true)
    Optional<Order> lockReadById(@Param("id") String id);

    /**
     * 取一批已超时、仍在 PENDING 的订单并加行锁。
     * SKIP LOCKED：被别的事务（比如正在处理支付结果）锁住的订单直接跳过，下一轮再扫，不会互相阻塞。
     */
    @Query(value = """
            SELECT * FROM orders
            WHERE status = 'PENDING' AND created_at < :cutoff
            ORDER BY created_at
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Order> lockReadExpiredPending(@Param("cutoff") Instant cutoff, @Param("batchSize") int batchSize);
}
