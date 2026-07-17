#!/bin/bash
export LC_ALL=C
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

hq() { hive -S -e "$1" 2>&1 | grep -v -E 'SLF4J|JAVA_TOOL|Picked up|Logging init|^$'; }

MYSQL="mysql -h tier5_stu_kf_mysql -u root -proot test_db"

echo '========================================'
echo '阶段4：Hive -> MySQL 同步'
echo '========================================'

# ---- 1. MySQL 建表 ----
echo '[1/5] MySQL建表...'
$MYSQL -e "
DROP TABLE IF EXISTS dws_hourly_sales;
CREATE TABLE dws_hourly_sales (
    hour VARCHAR(16) NOT NULL PRIMARY KEY,
    total_sales DECIMAL(12,2) NOT NULL DEFAULT 0,
    total_orders INT NOT NULL DEFAULT 0,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DROP TABLE IF EXISTS dws_hourly_top_products;
CREATE TABLE dws_hourly_top_products (
    hour VARCHAR(16) NOT NULL,
    product_id INT NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    sales DECIMAL(12,2) NOT NULL DEFAULT 0,
    \`rank\` INT NOT NULL,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    PRIMARY KEY (hour, product_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
" 2>/dev/null
echo '  MySQL表已创建'

# ---- 2. 导出 Hive DWS -> CSV ----
echo '[2/5] 导出 dws_hourly_sales...'
hq "USE ecdw; SELECT CONCAT_WS('\t', hour, total_sales, total_orders, window_start, window_end) FROM dws_hourly_sales;" > /tmp/sales.tsv
wc -l /tmp/sales.tsv | xargs echo '  导出行数:'

echo '[3/5] 导出 dws_hourly_top_products...'
hq "USE ecdw; SELECT CONCAT_WS('\t', hour, product_id, product_name, sales, rank, window_start, window_end) FROM dws_hourly_top_products;" > /tmp/top.tsv
wc -l /tmp/top.tsv | xargs echo '  导出行数:'

# ---- 3. 导入 MySQL ----
echo '[4/5] 导入 MySQL...'

$MYSQL -e "
LOAD DATA LOCAL INFILE '/tmp/sales.tsv'
INTO TABLE dws_hourly_sales
FIELDS TERMINATED BY '\t'
(hour, total_sales, total_orders, window_start, window_end);
" 2>/dev/null

SALES_CNT=$($MYSQL -e "SELECT COUNT(*) FROM dws_hourly_sales;" 2>/dev/null | tail -1)
echo "  dws_hourly_sales: ${SALES_CNT} 行"

$MYSQL -e "
LOAD DATA LOCAL INFILE '/tmp/top.tsv'
INTO TABLE dws_hourly_top_products
FIELDS TERMINATED BY '\t'
(hour, product_id, product_name, sales, \`rank\`, window_start, window_end);
" 2>/dev/null

TOP_CNT=$($MYSQL -e "SELECT COUNT(*) FROM dws_hourly_top_products;" 2>/dev/null | tail -1)
echo "  dws_hourly_top_products: ${TOP_CNT} 行"

# ---- 4. 校验 ----
echo '[5/5] 数据校验...'
echo ''
echo '  Hive vs MySQL 对比:'
echo '  --------------------'

H_SALES=$(hq "USE ecdw; SELECT COUNT(*), CAST(SUM(total_sales) AS DECIMAL(14,2)) FROM dws_hourly_sales;" | tail -1)
M_SALES=$($MYSQL -e "SELECT COUNT(*), SUM(total_sales) FROM dws_hourly_sales;" 2>/dev/null | tail -1)

echo "  hourly_sales  : Hive=$H_SALES"
echo "                  MySQL=$M_SALES"

H_TOP=$(hq "USE ecdw; SELECT COUNT(*), CAST(SUM(sales) AS DECIMAL(14,2)) FROM dws_hourly_top_products;" | tail -1)
M_TOP=$($MYSQL -e "SELECT COUNT(*), SUM(sales) FROM dws_hourly_top_products;" 2>/dev/null | tail -1)

echo "  top_products  : Hive=$H_TOP"
echo "                  MySQL=$M_TOP"

# ---- 5. MySQL 抽样 ----
echo ''
echo '  MySQL 抽样 (2023-11-11 10:00):'
$MYSQL -e "
SELECT hour, total_sales, total_orders
FROM dws_hourly_sales WHERE hour='2023-11-11 10:00';
" 2>/dev/null

echo ''
echo '========================================'
echo '阶段4 同步完成！'
echo '========================================'
