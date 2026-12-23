package com.zxkgbwl.saga.inbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface InboxRepository extends JpaRepository<InboxEvent, String> {
    /**
     * 尝试登记一个已处理事件。
     *
     * @return 1 = 首次处理；0 = event_id 已存在（重复投递）
     */

    @Modifying
    @Query(value = """
            INSERT IGNORE INTO inbox_event (event_id, type, received_at)
            VALUES (:eventId, :type, NOW(3))
            """, nativeQuery = true)
    int insertIgnore(@Param("eventId") String eventId, @Param("type") String type);

}
