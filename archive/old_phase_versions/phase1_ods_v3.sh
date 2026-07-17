#!/bin/bash
# ============================================================
# 阶段1 v3：ODS 层构建
# 修复点：容器 fs.defaultFS=file:///，Hive 需显式指定 hdfs:// 前缀
# ============================================================

export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

echo '========================================'
echo '阶段1：ODS 层构建 (修复 fs.defaultFS)'
echo '========================================'

# ---- 1. 重建数据库 ----
echo '--- Step 1: 重建数据库 ---'
hive -e "
DROP DATABASE IF EXISTS ecdw CASCADE;
CREATE DATABASE ecdw COMMENT '电商数据仓库';
"

# ---- 2. 创建 ODS 外部表（显式 hdfs:// 路径）----
echo ''
echo '--- Step 2: 创建 ODS 外部表 ---'
hive -e "
USE ecdw;

CREATE EXTERNAL TABLE IF NOT EXISTS ods_order (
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

# ---- 3. 创建临时表指向 HDFS 原始数据 ----
echo ''
echo '--- Step 3: 创建临时表指向 HDFS 原始CSV ---'
hive -e "
USE ecdw;

DROP TABLE IF EXISTS ods_source_tmp;
CREATE EXTERNAL TABLE ods_source_tmp (
    order_id    INT,
    user_id     INT,
    product_id  INT,
    amount      DECIMAL(10,2),
    create_time STRING,
    status      INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:9000/data/realtime_dw/source';

SELECT COUNT(*) AS source_rows FROM ods_source_tmp;
"

# ---- 4. 动态分区加载 ----
echo ''
echo '--- Step 4: 动态分区加载（预计1-2分钟）---'
hive -e "
SET fs.defaultFS=hdfs://namenode:9000;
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
FROM ods_source_tmp
WHERE create_time IS NOT NULL AND create_time != '';
"

# ---- 5. 清理临时表 ----
echo ''
echo '--- Step 5: 清理 ---'
hive -e "USE ecdw; DROP TABLE IF EXISTS ods_source_tmp;"

# ---- 6. 验证 ----
echo ''
echo '--- Step 6: 验证 ---'
hive -e "
SET fs.defaultFS=hdfs://namenode:9000;

USE ecdw;

SELECT '总记录数' AS metric, CAST(COUNT(*) AS STRING) AS value FROM ods_order;

SELECT SUBSTR(dt, 1, 4) AS year, COUNT(*) AS cnt
FROM ods_order GROUP BY SUBSTR(dt, 1, 4) ORDER BY year;

SELECT status, COUNT(*) AS cnt
FROM ods_order GROUP BY status ORDER BY status;

SELECT '2023-11-11 大促数据' AS info;
SELECT dt, hr, COUNT(*) AS cnt,
       CAST(SUM(amount) AS DECIMAL(12,2)) AS sales
FROM ods_order WHERE dt='2023-11-11'
GROUP BY dt, hr ORDER BY sales DESC LIMIT 5;
"

echo ''
echo '========================================'
echo '阶段1 ODS 层构建完成！'
echo '========================================'
