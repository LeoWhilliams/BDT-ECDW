#!/bin/bash
export LC_ALL=C
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

# 静音函数：过滤掉已知噪音，保留真正的错误
hq() { hive -S -e "$1" 2>&1 | grep -v -E 'SLF4J|JAVA_TOOL|Picked up|Logging init|^$'; }

echo '========================================'
echo '阶段2：DWD 层构建'
echo '========================================'

# ---- 1. 创建商品维度表 ----
echo '[1/4] 创建 dim_product...'
hq "
USE ecdw;
DROP TABLE IF EXISTS dim_product;
CREATE TABLE dim_product (
    product_id INT, product_name STRING,
    price DECIMAL(10,2), category STRING
) ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
  STORED AS TEXTFILE;
LOAD DATA LOCAL INPATH '/root/BDT-ECDW/realtime_dw/data/product_dimension.csv'
  INTO TABLE dim_product;
"

CNT=$(hq "USE ecdw; SELECT COUNT(*) FROM dim_product;" | tail -1)
echo "  商品维度: ${CNT} 条 (预期200)"

# ---- 2. 创建 DWD 表 ----
echo '[2/4] 创建 dwd_order (PARQUET)...'
hq "
USE ecdw;
DROP TABLE IF EXISTS dwd_order;
CREATE TABLE dwd_order (
    order_id INT, user_id INT, product_id INT,
    product_name STRING, amount DECIMAL(10,2),
    create_time STRING, status INT, dt STRING, hr INT
) STORED AS PARQUET;
"

# ---- 3. ETL: ODS -> DWD (过滤status=4 + 关联维度) ----
echo '[3/4] ETL: 清洗+关联...'

hq "
SET hive.auto.convert.join = true;
SET hive.auto.convert.join.noconditionaltask.size = 50000000;

USE ecdw;

INSERT OVERWRITE TABLE dwd_order
SELECT
    o.order_id, o.user_id, o.product_id,
    COALESCE(p.product_name, 'UNKNOWN') AS product_name,
    o.amount, o.create_time, o.status, o.dt, o.hr
FROM ods_order o
LEFT JOIN dim_product p ON o.product_id = p.product_id
WHERE o.status != 4;
"

DWD_CNT=$(hq "USE ecdw; SELECT COUNT(*) FROM dwd_order;" | tail -1)
echo "  DWD记录: ${DWD_CNT}"

# ---- 4. 验证 ----
echo '[4/4] 验证...'
echo ''
echo '  年份分布:'
hq "USE ecdw; SELECT SUBSTR(dt,1,4) yr, COUNT(*) cnt FROM dwd_order GROUP BY SUBSTR(dt,1,4);"

echo '  状态分布:'
hq "USE ecdw; SELECT status, COUNT(*) cnt FROM dwd_order GROUP BY status ORDER BY status;"

echo '  status=4 检查(应为0):'
hq "USE ecdw; SELECT COUNT(*) AS status4_cnt FROM dwd_order WHERE status=4;"

echo '  NULL product_name检查(应为0):'
hq "USE ecdw; SELECT COUNT(*) AS null_name FROM dwd_order WHERE product_name IS NULL;"

echo ''
echo '  抽样 (2023-11-11):'
hq "USE ecdw; SELECT * FROM dwd_order WHERE dt='2023-11-11' LIMIT 3;"

echo ''
echo '========================================'
echo '阶段2 DWD 完成！'
echo '========================================'
