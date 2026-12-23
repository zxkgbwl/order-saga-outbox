package com.zxkgbwl.saga.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {

    /**
     * 按主键顺序取一批待发送事件并加行锁。
     * SKIP LOCKED 让多个 relay 实例并行时互不阻塞、不会重复抢同一批；
     * 按 id 顺序发送，配合 aggregateId 作分区键，保证同一订单的事件有序。
     */

    @Query(value = """
            SELECT * FROM outbox_event
                        WHERE status = 'NEW'
                        ORDER BY id
                        LIMIT :batchSize
                        FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> lockNextBatch(@Param("batchSize") int batchSize);
}
