#!/bin/bash
# ============================================================
# 阶段1 v4：ODS 层 — LOAD DATA LOCAL INPATH 方案
# 绕过 HDFS 外部表读取问题，直接本地加载
# ============================================================

export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

DATA_DIR=/root/BDT-ECDW/realtime_dw/data

echo '========================================'
echo '阶段1 v4：ODS 层 (LOAD DATA LOCAL)'
echo '========================================'

# ---- 1. 重建数据库 ----
echo '--- Step 1: 重建 ---'
hive -e "DROP DATABASE IF EXISTS ecdw CASCADE; CREATE DATABASE ecdw;"

# ---- 2. 创建非分区临时表（内部表）----
echo ''
echo '--- Step 2: 创建内部暂存表 ---'
hive -e "
USE ecdw;
DROP TABLE IF EXISTS ods_staging;
CREATE TABLE ods_staging (
    order_id    INT,
    user_id     INT,
    product_id  INT,
    amount      DECIMAL(10,2),
    create_time STRING,
    status      INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE;
"

# ---- 3. 逐文件 LOAD DATA LOCAL INPATH ----
echo ''
echo '--- Step 3: 加载数据 (LOAD DATA LOCAL) ---'

# 加载所有订单文件
for year in 2023 2024; do
    for f in $DATA_DIR/order_data_$year/*.csv; do
        fname=$(basename "$f")
        hive -e "USE ecdw; LOAD DATA LOCAL INPATH '$f' INTO TABLE ods_staging;"
        echo "  $fname"
    done
done

# ---- 4. 验证暂存表 ----
echo ''
echo '--- Step 4: 验证暂存表 ---'
hive -e "
USE ecdw;
SELECT COUNT(*) AS staging_total FROM ods_staging;
SELECT SUBSTR(create_time, 1, 4) AS year, COUNT(*) FROM ods_staging
GROUP BY SUBSTR(create_time, 1, 4);
"

# ---- 5. 创建分区 ODS 表 ----
echo ''
echo '--- Step 5: 创建分区 ODS 外部表 ---'
hive -e "
USE ecdw;
DROP TABLE IF EXISTS ods_order;
CREATE EXTERNAL TABLE ods_order (
    order_id    INT,
    user_id     INT,
    product_id  INT,
    amount      DECIMAL(10,2),
    create_time STRING,
    status      INT
)
PARTITIONED BY (dt STRING, hr INT)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:9000/data/realtime_dw/ods/ods_order';
"

# ---- 6. 动态分区 INSERT ----
echo ''
echo '--- Step 6: 分区写入 ---'
hive -e "
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.max.dynamic.partitions = 50000;
SET hive.exec.max.dynamic.partitions.pernode = 50000;

USE ecdw;

INSERT OVERWRITE TABLE ods_order PARTITION(dt, hr)
SELECT
    order_id, user_id, product_id, amount, create_time, status,
    SUBSTR(create_time, 1, 10) AS dt,
    CAST(SUBSTR(create_time, 12, 2) AS INT) AS hr
FROM ods_staging
WHERE create_time IS NOT NULL AND create_time != '';
"

# ---- 7. 清理 + 验证 ----
echo ''
echo '--- Step 7: 清理暂存表 ---'
hive -e "USE ecdw; DROP TABLE IF EXISTS ods_staging;"

echo ''
echo '--- Step 8: 最终验证 ---'
hive -e "
USE ecdw;

SELECT '总记录数' AS metric, CAST(COUNT(*) AS STRING) AS value FROM ods_order;

SELECT SUBSTR(dt, 1, 4) AS year, COUNT(*) AS cnt
FROM ods_order GROUP BY SUBSTR(dt, 1, 4) ORDER BY year;

SELECT status, COUNT(*) AS cnt
FROM ods_order GROUP BY status ORDER BY status;

-- 大促日数据
SELECT dt, hr, COUNT(*) AS orders,
       CAST(SUM(amount) AS DECIMAL(12,2)) AS sales
FROM ods_order WHERE dt='2023-11-11'
GROUP BY dt, hr ORDER BY sales DESC LIMIT 5;
"

echo ''
echo '========================================'
echo '阶段1 ODS 层构建完成！'
echo '========================================'
