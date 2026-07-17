-- ============================================================
-- 脚本名称 : agg_dws.hql
-- 用途     : DWD → DWS 数据聚合
-- 处理逻辑 :
--     1. 每小时销售汇总：SUM(amount), COUNT(DISTINCT order_id)
--     2. 每小时TOP10商品：ROW_NUMBER() OVER (PARTITION BY dt, hr ORDER BY SUM(amount) DESC)
-- 依赖     : dwd_order 表必须已存在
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

-- ============================================================
-- 1. 每小时销售汇总
-- 粒度：dt + hr
-- 指标：总销售额、总订单量
-- ============================================================

INSERT OVERWRITE TABLE dws_hourly_sales PARTITION(dt, hr)
SELECT
    CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00') AS hour,
    CAST(SUM(amount) AS DECIMAL(12,2))                        AS total_sales,
    COUNT(DISTINCT order_id)                                  AS total_orders,
    CAST(CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00:00') AS TIMESTAMP) AS window_start,
    CAST(CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':59:59') AS TIMESTAMP) AS window_end,
    dt,
    hr
FROM ecdw.dwd_order
GROUP BY dt, hr;

-- ============================================================
-- 2. 每小时TOP10商品（按销售额排名）
-- 粒度：dt + hr + product_id
-- 使用子查询 + WHERE rank <= 10（Hive 兼容写法）
-- ============================================================

INSERT OVERWRITE TABLE dws_hourly_top_products PARTITION(dt, hr)
SELECT
    hour,
    product_id,
    product_name,
    sales,
    rank,
    window_start,
    window_end,
    dt,
    hr
FROM (
    SELECT
        CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00') AS hour,
        product_id,
        product_name,
        CAST(SUM(amount) AS DECIMAL(12,2)) AS sales,
        ROW_NUMBER() OVER (
            PARTITION BY dt, hr
            ORDER BY SUM(amount) DESC
        ) AS rank,
        CAST(CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00:00') AS TIMESTAMP) AS window_start,
        CAST(CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':59:59') AS TIMESTAMP) AS window_end,
        dt,
        hr
    FROM ecdw.dwd_order
    GROUP BY dt, hr, product_id, product_name
) t
WHERE rank <= 10;

-- ============================================================
-- 验证
-- ============================================================

-- 1. 每小时汇总概览
SELECT '=== 每小时销售汇总 TOP20（按销售额降序）===' AS info;
SELECT hour, total_sales, total_orders
FROM ecdw.dws_hourly_sales
ORDER BY total_sales DESC
LIMIT 20;

-- 2. 汇总统计
SELECT '--- 汇总统计 ---' AS info;
SELECT
    COUNT(DISTINCT dt, hr) AS hourly_periods,
    CAST(SUM(total_orders) AS STRING) AS total_orders_dws,
    CAST(SUM(total_sales) AS STRING) AS total_sales_dws
FROM ecdw.dws_hourly_sales;

-- 3. TOP10 商品抽查
SELECT '=== TOP10 抽查：2023-11-11 大促日 ===' AS info;
SELECT hour, rank, product_id, product_name, sales
FROM ecdw.dws_hourly_top_products
WHERE dt = '2023-11-11'
ORDER BY hr, rank;

-- 4. 检查排名连续性
SELECT '--- 排名分布检查（是否存在缺档）---' AS info;
SELECT dt, hr, COUNT(*) as top_n_count
FROM ecdw.dws_hourly_top_products
GROUP BY dt, hr
HAVING COUNT(*) != 10
LIMIT 20;

-- 5. 与 DWD 层交叉验证（随机抽一个小时）
SELECT '=== DWD vs DWS 交叉验证（随机抽取 dt=2023-06-18, hr=12）===' AS info;
-- DWD 明细聚合
SELECT 'DWD直接聚合' AS source,
       CAST(SUM(amount) AS DECIMAL(12,2)) AS total_sales,
       COUNT(DISTINCT order_id) AS total_orders
FROM ecdw.dwd_order
WHERE dt = '2023-06-18' AND hr = 12
UNION ALL
-- DWS 汇总值
SELECT 'DWS汇总值' AS source, total_sales, total_orders
FROM ecdw.dws_hourly_sales
WHERE dt = '2023-06-18' AND hr = 12;
