-- ============================================================
-- ClickHouse 初始化脚本
-- 执行: docker exec -i clickhouse clickhouse-client --user admin --password admin123 < init.sql
-- ============================================================

-- 1. 创建数据库
CREATE DATABASE IF NOT EXISTS dw_realtime;

-- 2. 每小时销售汇总表
--    ReplacingMergeTree: 按 update_time 保留最新版本，幂等写入
DROP TABLE IF EXISTS dw_realtime.dws_hourly_sales;
CREATE TABLE dw_realtime.dws_hourly_sales (
    hour         String,
    dt           String,
    hr           Int32,
    total_sales  Decimal(14,2),
    total_orders UInt64,
    window_start DateTime,
    window_end   DateTime,
    update_time  DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(update_time)
PARTITION BY toYYYYMM(window_start)
ORDER BY hour
SETTINGS index_granularity = 8192;

-- 3. 每小时TOP10商品表
DROP TABLE IF EXISTS dw_realtime.dws_hourly_top_products;
CREATE TABLE dw_realtime.dws_hourly_top_products (
    hour         String,
    dt           String,
    hr           Int32,
    product_id   Int32,
    product_name String,
    sales        Decimal(14,2),
    rank         UInt8,
    window_start DateTime,
    window_end   DateTime,
    update_time  DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(update_time)
PARTITION BY toYYYYMM(window_start)
ORDER BY (hour, product_id)
SETTINGS index_granularity = 8192;

-- 4. 实时订单流明细表 (大屏滚动展示最新订单)
DROP TABLE IF EXISTS dw_realtime.realtime_orders;
CREATE TABLE dw_realtime.realtime_orders (
    order_id     UInt64,
    user_id      UInt32,
    product_id   UInt32,
    product_name String,
    amount       Decimal(10,2),
    create_time  DateTime,
    status       UInt8,
    dt           String,
    hr           Int32,
    ingest_time  DateTime DEFAULT now()
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(ingest_time)
ORDER BY (dt, hr, order_id)
TTL ingest_time + INTERVAL 7 DAY  -- 自动清理7天前数据
SETTINGS index_granularity = 8192;

-- 5. 物化视图：实时每分钟聚合 (比Flink窗口更细粒度)
DROP VIEW IF EXISTS dw_realtime.mv_minutely_sales;
CREATE MATERIALIZED VIEW dw_realtime.mv_minutely_sales
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(minute)
ORDER BY minute
AS SELECT
    toStartOfMinute(create_time) AS minute,
    countState()                 AS order_count,
    sumState(amount)             AS total_sales,
    uniqState(user_id)           AS unique_users
FROM dw_realtime.realtime_orders
GROUP BY minute;

-- 验证
SELECT 'ClickHouse 初始化完成' AS status;
SHOW TABLES FROM dw_realtime;
