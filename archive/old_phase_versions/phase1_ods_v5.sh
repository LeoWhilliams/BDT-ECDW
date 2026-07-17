#!/bin/bash
# ============================================================
# 阶段1 v5：ODS 层 — 静默输出 + 内部表方案
# 修复：① -S 静默 + stderr 重定向  ② 内部表（避免HDFS读问题）
# ============================================================

export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH
HIVE="hive -S 2>/dev/null"   # -S 静默日志, stderr 重定向噪音
DATA_DIR=/root/BDT-ECDW/realtime_dw/data

echo '========================================'
echo '阶段1：ODS 层构建'
echo '========================================'

# ---- 1. 重建 ----
echo '[1/6] 重建数据库...'
$HIVE -e "DROP DATABASE IF EXISTS ecdw CASCADE; CREATE DATABASE ecdw;"

# ---- 2. 创建内部暂存表 ----
echo '[2/6] 创建暂存表并加载数据...'
$HIVE -e "
USE ecdw;
DROP TABLE IF EXISTS ods_staging;
CREATE TABLE ods_staging (
    order_id INT, user_id INT, product_id INT,
    amount DECIMAL(10,2), create_time STRING, status INT
) ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE;
"

for year in 2023 2024; do
    for f in $DATA_DIR/order_data_$year/*.csv; do
        $HIVE -e "USE ecdw; LOAD DATA LOCAL INPATH '$f' INTO TABLE ods_staging;"
    done
done

CNT=$($HIVE -e "USE ecdw; SELECT COUNT(*) FROM ods_staging;" 2>/dev/null | tail -1)
echo "  暂存表记录数: $CNT"

# ---- 3. 创建 ODS 分区表（内部表，PARQUET）----
echo '[3/6] 创建 ODS 分区表...'
$HIVE -e "
USE ecdw;
DROP TABLE IF EXISTS ods_order;
CREATE TABLE ods_order (
    order_id    INT,
    user_id     INT,
    product_id  INT,
    amount      DECIMAL(10,2),
    create_time STRING,
    status      INT
)
PARTITIONED BY (dt STRING, hr INT)
STORED AS PARQUET;
"

# ---- 4. 动态分区 INSERT ----
echo '[4/6] 分区写入 (约110万条，预计1-2分钟)...'
$HIVE -e "
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.max.dynamic.partitions = 50000;
SET hive.exec.max.dynamic.partitions.pernode = 50000;
SET hive.optimize.sort.dynamic.partition = true;
SET mapreduce.map.memory.mb = 2048;
SET mapreduce.reduce.memory.mb = 2048;

USE ecdw;

INSERT OVERWRITE TABLE ods_order PARTITION(dt, hr)
SELECT
    order_id, user_id, product_id, amount, create_time, status,
    SUBSTR(create_time, 1, 10) AS dt,
    CAST(SUBSTR(create_time, 12, 2) AS INT) AS hr
FROM ods_staging
WHERE create_time IS NOT NULL AND create_time != ''
DISTRIBUTE BY dt, hr;
"

if [ $? -ne 0 ]; then
    echo '  [ERROR] INSERT 失败！保留暂存表供手动调试'
    exit 1
fi

# ---- 5. 清理暂存表 ----
echo '[5/6] 清理暂存表...'
$HIVE -e "USE ecdw; DROP TABLE IF EXISTS ods_staging;"

# ---- 6. 验证 ----
echo '[6/6] 验证...'
echo ''
$HIVE -e "
USE ecdw;
SELECT '总记录数' AS metric, CAST(COUNT(*) AS STRING) AS value FROM ods_order;
SELECT SUBSTR(dt,1,4) AS year, COUNT(*) AS cnt FROM ods_order GROUP BY SUBSTR(dt,1,4);
SELECT status, COUNT(*) AS cnt FROM ods_order GROUP BY status ORDER BY status;
"
echo '  分区示例:'
$HIVE -e "USE ecdw; SHOW PARTITIONS ods_order;" 2>/dev/null | head -5

echo ''
echo '  大促日(2023-11-11) TOP5小时:'
$HIVE -e "
USE ecdw;
SELECT dt, hr, COUNT(*) AS orders, CAST(SUM(amount) AS DECIMAL(12,2)) AS sales
FROM ods_order WHERE dt='2023-11-11'
GROUP BY dt, hr ORDER BY sales DESC LIMIT 5;
"

echo ''
echo '========================================'
echo '阶段1 ODS 层构建完成！'
echo '========================================'
