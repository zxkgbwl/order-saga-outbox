package com.zxkgbwl.saga.inventory;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;

public interface ReservationRepository extends JpaRepository<Reservation, String> {
    /**
     * 加行锁读取。PaymentFailed 和 OrderCancelled 可能在不同线程/实例上同时到达，
     * 加锁后第二个处理者会等第一个提交，再看到 RELEASED 状态而直接跳过，库存不会被回补两次。
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select r from Reservation r where r.orderId = :orderId")
    Optional<Reservation> lockReadByOrderId(@Param("orderId") String orderId);
}
