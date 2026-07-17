#!/bin/bash
# ============================================================
# ClickHouse 建表 + 数据导入
# 数据从 MySQL DWS 表导入到 ClickHouse
# ============================================================
export LC_ALL=C

echo '=== ClickHouse 建表 ==='

# 建表
docker exec clickhouse clickhouse-client -q "
CREATE DATABASE IF NOT EXISTS ecdw;

-- 每小时销售汇总（MergeTree 引擎，按小时排序）
DROP TABLE IF EXISTS ecdw.dws_hourly_sales;
CREATE TABLE ecdw.dws_hourly_sales (
    hour          String,
    total_sales   Decimal(14,2),
    total_orders  UInt32,
    window_start  DateTime,
    window_end    DateTime
) ENGINE = MergeTree()
ORDER BY (hour);

-- 每小时TOP10商品
DROP TABLE IF EXISTS ecdw.dws_hourly_top_products;
CREATE TABLE ecdw.dws_hourly_top_products (
    hour          String,
    product_id    UInt32,
    product_name  String,
    sales         Decimal(14,2),
    rank          UInt8,
    window_start  DateTime,
    window_end    DateTime
) ENGINE = MergeTree()
ORDER BY (hour, rank);

-- 商品维度表
DROP TABLE IF EXISTS ecdw.product;
CREATE TABLE ecdw.product (
    product_id    UInt32,
    product_name  String,
    price         Decimal(10,2),
    category      String
) ENGINE = MergeTree()
ORDER BY product_id;
"

echo 'OK: 表已创建'

# 从 MySQL 导入数据（ClickHouse 的 MySQL 表引擎直接读）
echo ''
echo '=== 从 MySQL 导入数据 ==='

docker exec clickhouse clickhouse-client -q "
-- 创建 MySQL 外部表映射
DROP TABLE IF EXISTS ecdw.src_sales;
CREATE TABLE ecdw.src_sales
ENGINE = MySQL('tier5_stu_kf_mysql:3306', 'test_db', 'dws_hourly_sales', 'root', 'root');

DROP TABLE IF EXISTS ecdw.src_top;
CREATE TABLE ecdw.src_top
ENGINE = MySQL('tier5_stu_kf_mysql:3306', 'test_db', 'dws_hourly_top_products', 'root', 'root');

DROP TABLE IF EXISTS ecdw.src_product;
CREATE TABLE ecdw.src_product
ENGINE = MySQL('tier5_stu_kf_mysql:3306', 'test_db', 'product', 'root', 'root');

-- 导入数据
INSERT INTO ecdw.dws_hourly_sales SELECT * FROM ecdw.src_sales;
INSERT INTO ecdw.dws_hourly_top_products SELECT * FROM ecdw.src_top;
INSERT INTO ecdw.product SELECT * FROM ecdw.src_product;

-- 清理外部映射
DROP TABLE IF EXISTS ecdw.src_sales;
DROP TABLE IF EXISTS ecdw.src_top;
DROP TABLE IF EXISTS ecdw.src_product;
"

echo ''
echo '=== 验证 ==='
docker exec clickhouse clickhouse-client -q "
SELECT 'dws_hourly_sales', COUNT(*) FROM ecdw.dws_hourly_sales
UNION ALL
SELECT 'dws_hourly_top_products', COUNT(*) FROM ecdw.dws_hourly_top_products
UNION ALL
SELECT 'product', COUNT(*) FROM ecdw.product;
"

echo ''
echo '=== 性能测试: 聚合查询 ==='
docker exec clickhouse clickhouse-client -q "
SELECT category,
       SUM(sales) AS total,
       COUNT(*) AS cnt
FROM ecdw.dws_hourly_top_products t
JOIN ecdw.product p ON t.product_id = p.product_id
GROUP BY category
ORDER BY total DESC;
" --time

echo ''
echo '=== 全表扫描测试 ==='
docker exec clickhouse clickhouse-client -q "
SELECT COUNT(*), SUM(total_sales)
FROM ecdw.dws_hourly_sales;
" --time

echo ''
echo 'DONE: ClickHouse 数据导入完成'
