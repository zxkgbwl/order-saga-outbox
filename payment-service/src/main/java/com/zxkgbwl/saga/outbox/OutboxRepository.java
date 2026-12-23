package com.zxkgbwl.saga.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {

    /** 按 id 顺序取一批待发送事件并加行锁；SKIP LOCKED 让多个 relay 实例互不阻塞。 */
    @Query(value = """
            SELECT * FROM outbox_event
            WHERE status = 'NEW'
            ORDER BY id
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> lockReadNextBatch(@Param("batchSize") int batchSize);
}


