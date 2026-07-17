#!/bin/bash
export LC_ALL=C
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

hq() { hive -S -e "$1" 2>&1 | grep -v -E 'SLF4J|JAVA_TOOL|Picked up|Logging init|^$'; }

echo '========================================'
echo '阶段3：DWS 层构建'
echo '========================================'

# ---- 1. 建表 ----
echo '[1/3] 创建 DWS 表...'

hq "
USE ecdw;

DROP TABLE IF EXISTS dws_hourly_sales;
CREATE TABLE dws_hourly_sales (
    hour STRING, total_sales DECIMAL(12,2), total_orders INT,
    window_start TIMESTAMP, window_end TIMESTAMP,
    dt STRING, hr INT
) STORED AS PARQUET;

DROP TABLE IF EXISTS dws_hourly_top_products;
CREATE TABLE dws_hourly_top_products (
    hour STRING, product_id INT, product_name STRING,
    sales DECIMAL(12,2), rank INT,
    window_start TIMESTAMP, window_end TIMESTAMP,
    dt STRING, hr INT
) STORED AS PARQUET;
"

# ---- 2. 聚合 ----
echo '[2/3] 聚合写入...'

hq "
SET hive.exec.dynamic.partition.mode = nonstrict;
SET mapreduce.map.memory.mb = 2048;
SET mapreduce.reduce.memory.mb = 2048;

USE ecdw;

-- 每小时销售汇总
INSERT OVERWRITE TABLE dws_hourly_sales
SELECT
    CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00') AS hour,
    CAST(SUM(amount) AS DECIMAL(12,2)) AS total_sales,
    COUNT(DISTINCT order_id) AS total_orders,
    CAST(CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00:00') AS TIMESTAMP) AS window_start,
    CAST(CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':59:59') AS TIMESTAMP) AS window_end,
    dt, hr
FROM dwd_order GROUP BY dt, hr;

-- TOP10商品
INSERT OVERWRITE TABLE dws_hourly_top_products
SELECT hour, product_id, product_name, sales, rank, window_start, window_end, dt, hr
FROM (
    SELECT
        CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00') AS hour,
        product_id, product_name,
        CAST(SUM(amount) AS DECIMAL(12,2)) AS sales,
        ROW_NUMBER() OVER (PARTITION BY dt, hr ORDER BY SUM(amount) DESC) AS rank,
        CAST(CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00:00') AS TIMESTAMP) AS window_start,
        CAST(CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':59:59') AS TIMESTAMP) AS window_end,
        dt, hr
    FROM dwd_order
    GROUP BY dt, hr, product_id, product_name
) t WHERE rank <= 10;
"

# ---- 3. 验证 ----
echo '[3/3] 验证...'
echo ''

hq "USE ecdw; SELECT COUNT(*) AS hourly_periods FROM dws_hourly_sales;" | tail -1 | xargs echo '  每小时汇总记录数:'

hq "USE ecdw; SELECT COUNT(*) AS top_records FROM dws_hourly_top_products;" | tail -1 | xargs echo '  TOP10总记录数:'

echo '  销售额 TOP5 小时:'
hq "USE ecdw; SELECT hour, total_sales, total_orders FROM dws_hourly_sales ORDER BY total_sales DESC LIMIT 5;"

echo ''
echo '  2023-11-11 双11 TOP5 商品 (第一个高峰时段):'
hq "USE ecdw; SELECT hour, rank, product_id, product_name, sales FROM dws_hourly_top_products WHERE dt='2023-11-11' AND hr=10 ORDER BY rank;"

echo ''
echo '========================================'
echo '阶段3 DWS 完成！'
echo '========================================'
