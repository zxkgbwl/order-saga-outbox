package com.zxkgbwl.saga.inventory;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface StockRepository extends JpaRepository<Stock, String> {

    /**
     * 原子扣减：条件 available >= qty 写在 WHERE 里，由数据库保证"检查 + 扣减"不可分割，
     * 并发下不会超卖。返回 1 表示扣减成功，0 表示库存不足或商品不存在。
     */

    @Modifying
    @Query(value = """
            UPDATE stock SET available = available - :qty, updated_at = now(3)
            WHERE sku = :sku AND available >= :qty
            """, nativeQuery = true)
    int tryDeduct(@Param("sku") String sku, @Param("qty") int qty);


    /**回补库存（补偿动作）*/

    @Modifying
    @Query(value = """
            UPDATE stock SET available = available + :qty, updated_at = now(3)
            WHERE sku = :sku
            """, nativeQuery = true)
    int add(@Param("sku") String sku, @Param("qty") int qty);

}
