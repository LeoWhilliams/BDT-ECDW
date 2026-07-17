-- ============================================================
-- Flink SQL 实时计算任务
-- 提交方式:
--   1. 启动 Flink SQL Client:
--      docker exec -it tier5_stu_kf_flink-jobmanager /opt/flink/bin/sql-client.sh
--   2. 在 SQL Client 中逐段执行以下 SQL
--   或者打包为 Jar，通过 Flink Web UI (:8081) 提交
-- ============================================================

-- ============================================================
-- Part 1: 环境设置
-- ============================================================
SET 'execution.checkpointing.interval' = '10s';
SET 'state.backend' = 'rocksdb';
SET 'table.exec.state.ttl' = '86400000';   -- 状态保留 24 小时
SET 'parallelism.default' = '2';

-- ============================================================
-- Part 2: Kafka 源表 — 订单流
-- ============================================================
DROP TABLE IF EXISTS order_stream;
CREATE TABLE order_stream (
    order_id     BIGINT,
    user_id      INT,
    product_id   INT,
    product_name STRING,
    amount       DECIMAL(10,2),
    create_time  STRING,
    status       INT,
    dt           STRING,
    hr           INT,
    event_time   AS TO_TIMESTAMP(create_time, 'yyyy-MM-dd HH:mm:ss'),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'order_stream',
    'properties.bootstrap.servers' = 'tier5_stu_kf_kafka:9092',
    'properties.group.id' = 'flink-order-aggregator',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true',
    'scan.startup.mode' = 'earliest-offset'
);

-- ============================================================
-- Part 3: 清洗过滤视图
-- ============================================================
CREATE TEMPORARY VIEW cleaned_orders AS
SELECT *
FROM order_stream
WHERE status != 4;  -- 过滤主动取消

-- ============================================================
-- Part 4: 每小时滚动窗口汇总 → Print (调试)
-- ============================================================
DROP TABLE IF EXISTS hourly_sales_print;
CREATE TABLE hourly_sales_print (
    hour         STRING,
    total_sales  DECIMAL(14,2),
    total_orders BIGINT,
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3)
) WITH (
    'connector' = 'print'
);

-- 调试: 查看窗口聚合结果
INSERT INTO hourly_sales_print
SELECT
    CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00') AS hour,
    CAST(SUM(amount) AS DECIMAL(14,2)) AS total_sales,
    COUNT(DISTINCT order_id) AS total_orders,
    TUMBLE_START(event_time, INTERVAL '1' HOUR) AS window_start,
    TUMBLE_END(event_time, INTERVAL '1' HOUR) AS window_end
FROM cleaned_orders
GROUP BY TUMBLE(event_time, INTERVAL '1' HOUR), dt, hr;

-- ============================================================
-- Part 5: TOP10 每小时商品 → Print (调试)
-- ============================================================
DROP TABLE IF EXISTS top10_print;
CREATE TABLE top10_print (
    hour         STRING,
    product_id   INT,
    product_name STRING,
    sales        DECIMAL(14,2),
    rnk          BIGINT,
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3)
) WITH (
    'connector' = 'print'
);

INSERT INTO top10_print
SELECT hour, product_id, product_name, sales, rnk, window_start, window_end
FROM (
    SELECT
        CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00') AS hour,
        product_id,
        product_name,
        CAST(SUM(amount) AS DECIMAL(14,2)) AS sales,
        ROW_NUMBER() OVER (
            PARTITION BY TUMBLE(event_time, INTERVAL '1' HOUR), dt, hr
            ORDER BY SUM(amount) DESC
        ) AS rnk,
        TUMBLE_START(event_time, INTERVAL '1' HOUR) AS window_start,
        TUMBLE_END(event_time, INTERVAL '1' HOUR) AS window_end
    FROM cleaned_orders
    GROUP BY TUMBLE(event_time, INTERVAL '1' HOUR), dt, hr, product_id, product_name
) WHERE rnk <= 10;

-- ============================================================
-- Part 6: Kafka Sink — 聚合结果写回 Kafka (可选)
-- ============================================================
DROP TABLE IF EXISTS hourly_agg_kafka;
CREATE TABLE hourly_agg_kafka (
    hour         STRING,
    dt           STRING,
    hr           INT,
    total_sales  DECIMAL(14,2),
    total_orders BIGINT,
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'dws_hourly_agg',
    'properties.bootstrap.servers' = 'tier5_stu_kf_kafka:9092',
    'format' = 'json'
);

INSERT INTO hourly_agg_kafka
SELECT
    CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00') AS hour,
    dt, hr,
    CAST(SUM(amount) AS DECIMAL(14,2)) AS total_sales,
    COUNT(DISTINCT order_id) AS total_orders,
    TUMBLE_START(event_time, INTERVAL '1' HOUR) AS window_start,
    TUMBLE_END(event_time, INTERVAL '1' HOUR) AS window_end
FROM cleaned_orders
GROUP BY TUMBLE(event_time, INTERVAL '1' HOUR), dt, hr;
