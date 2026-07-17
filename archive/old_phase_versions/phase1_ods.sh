#!/bin/bash
# ============================================================
# 阶段1：ODS 层构建
# 1. 创建 ecdw 数据库 + ods_order 外部表
# 2. 按 dt/hr 分区加载 CSV 数据
# 3. 修复 Hive 分区元数据
# ============================================================

export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

echo '========================================'
echo '阶段1：ODS 层构建'
echo '========================================'

# ---- 1. 创建数据库和外部表 ----
echo ''
echo '--- Step 1: 创建数据库和 ODS 表 ---'
hive -e "
CREATE DATABASE IF NOT EXISTS ecdw
COMMENT '电商数据仓库 (E-Commerce Data Warehouse)';

USE ecdw;

CREATE EXTERNAL TABLE IF NOT EXISTS ods_order (
    order_id    INT             COMMENT '订单ID',
    user_id     INT             COMMENT '用户ID',
    product_id  INT             COMMENT '商品ID',
    amount      DECIMAL(10,2)   COMMENT '订单金额',
    create_time STRING          COMMENT '订单创建时间',
    status      INT             COMMENT '订单状态 0-8'
)
PARTITIONED BY (dt STRING, hr INT)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/data/realtime_dw/ods/ods_order';

SHOW TABLES IN ecdw;
DESC ecdw.ods_order;
"

echo 'OK: ODS 表创建完成'

# ---- 2. 加载数据 ----
echo ''
echo '--- Step 2: 加载数据到 ODS 分区 ---'
echo '开始分区加载（约110万条，预计1-2分钟）...'

python3 /root/BDT-ECDW/scripts/ods/load_ods.py \
    --source /data/realtime_dw/source \
    --target /data/realtime_dw/ods/ods_order

echo 'OK: 数据加载完成'

# ---- 3. 修复分区 ----
echo ''
echo '--- Step 3: 修复 Hive 分区元数据 ---'
hive -e "
USE ecdw;
MSCK REPAIR TABLE ods_order;
"

echo 'OK: 分区已修复'

# ---- 4. 验证 ----
echo ''
echo '--- Step 4: 验证 ---'
hive -e "
USE ecdw;

-- 总记录数 (预期 ~1,100,448)
SELECT '总记录数' AS metric, CAST(COUNT(*) AS STRING) AS value FROM ods_order;

-- 分区数
SELECT '分区数' AS metric, CAST(COUNT(DISTINCT dt, hr) AS STRING) AS value FROM ods_order;

-- 年份分布
SELECT '年份分布' AS info;
SELECT SUBSTR(dt, 1, 4) AS year, COUNT(*) AS cnt
FROM ods_order GROUP BY SUBSTR(dt, 1, 4) ORDER BY year;

-- 状态分布
SELECT '状态分布' AS info;
SELECT status, COUNT(*) AS cnt
FROM ods_order GROUP BY status ORDER BY status;

-- 抽样: 2023-11-11 大促日
SELECT '2023-11-11 前10条' AS info;
SELECT * FROM ods_order WHERE dt='2023-11-11' LIMIT 10;
"

echo ''
echo '========================================'
echo '阶段1 ODS 层构建完成！'
echo '========================================'
