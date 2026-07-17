-- ============================================================
-- 脚本名称 : etl_dwd.hql
-- 用途     : ODS → DWD 数据清洗与转换
-- 处理逻辑 :
--     1. 从 ODS 层读取原始订单数据
--     2. 过滤 status=4（主动取消）的订单
--     3. LEFT JOIN dim_product 补全商品名称
--     4. 动态分区写入 DWD 表
-- 依赖     : ods_order 和 dim_product 表必须已存在
-- 作者     : 数据仓库建模项目
-- 日期     : 2026-07-17
-- ============================================================

USE ecdw;

-- ============================================================
-- 配置参数
-- ============================================================
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.max.dynamic.partitions = 50000;
SET hive.exec.max.dynamic.partitions.pernode = 50000;
SET hive.merge.mapfiles = true;
SET hive.merge.mapredfiles = true;
SET hive.merge.size.per.task = 256000000;
SET hive.exec.parallel = true;
SET hive.exec.parallel.thread.number = 8;
SET hive.auto.convert.join = true;
SET hive.auto.convert.join.noconditionaltask = true;
SET hive.auto.convert.join.noconditionaltask.size = 100000000;

-- ============================================================
-- DWD ETL 主流程
-- ============================================================

-- 说明：对于 ~110万数据的全量处理，这里使用 INSERT OVERWRITE + 动态分区
-- 直接按 ODS 的分区进行动态分区写入，Hive 会自动管理分区创建

INSERT OVERWRITE TABLE dwd_order PARTITION(dt, hr)
SELECT
    o.order_id,
    o.user_id,
    o.product_id,
    p.product_name,              -- 来自维表关联，补全商品名称
    o.amount,
    o.create_time,
    o.status,
    o.dt,                        -- 动态分区字段
    o.hr                         -- 动态分区字段
FROM ecdw.ods_order o
LEFT JOIN ecdw.dim_product p
    ON o.product_id = p.product_id
WHERE o.status != 4;              -- 过滤主动取消的订单

-- ============================================================
-- 验证
-- ============================================================

-- 1. 总体概览
SELECT '=== DWD 数据概览 ===' AS info;

-- 2. 总记录数
SELECT 'DWD总记录数' AS metric, CAST(COUNT(*) AS STRING) AS value FROM ecdw.dwd_order;

-- 3. 年份分布
SELECT '--- 年份分布 ---' AS info;
SELECT SUBSTR(dt, 1, 4) AS year, COUNT(*) AS cnt
FROM ecdw.dwd_order
GROUP BY SUBSTR(dt, 1, 4)
ORDER BY year;

-- 4. 状态分布
SELECT '--- 状态分布 ---' AS info;
SELECT status, COUNT(*) AS cnt
FROM ecdw.dwd_order
GROUP BY status
ORDER BY status;

-- 5. 检查 product_name 是否全部补全
SELECT '--- 维度关联检查 ---' AS info;
SELECT
    CASE WHEN product_name IS NULL THEN '未关联' ELSE '已关联' END AS dim_status,
    COUNT(*) AS cnt
FROM ecdw.dwd_order
GROUP BY CASE WHEN product_name IS NULL THEN '未关联' ELSE '已关联' END;

-- 6. 检查是否存在 status=4 的数据（应该为0）
SELECT '--- 过滤检查(status=4应为0) ---' AS info;
SELECT COUNT(*) AS status_4_cnt FROM ecdw.dwd_order WHERE status = 4;

-- 7. 分区数
SELECT '--- 分区数 ---' AS info;
SELECT COUNT(DISTINCT dt, hr) AS partition_count FROM ecdw.dwd_order;
