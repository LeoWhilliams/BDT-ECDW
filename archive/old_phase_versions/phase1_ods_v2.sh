#!/bin/bash
# ============================================================
# 阶段1 v2：ODS 层构建（纯 Hive SQL 方案）
# 不依赖 Python，直接通过 Hive 临时表 + 动态分区完成加载
# ============================================================

export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

echo '========================================'
echo '阶段1：ODS 层构建 (Hive SQL方案)'
echo '========================================'

# ---- 1. 清理并重建数据库和外部表 ----
echo ''
echo '--- Step 1: 重建数据库和 ODS 表 ---'

hive -e "
DROP DATABASE IF EXISTS ecdw CASCADE;
CREATE DATABASE ecdw COMMENT '电商数据仓库';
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
"

echo 'OK: 表已创建'

# ---- 2. 创建临时外部表指向 HDFS 原始 CSV ----
echo ''
echo '--- Step 2: 创建临时表映射原始CSV ---'

hive -e "
USE ecdw;

-- 临时表：指向整个 source 目录，递归读取所有 CSV
CREATE EXTERNAL TABLE IF NOT EXISTS ods_source_tmp (
    order_id    INT,
    user_id     INT,
    product_id  INT,
    amount      DECIMAL(10,2),
    create_time STRING,
    status      INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/data/realtime_dw/source';

-- 检查临时表可读
SELECT COUNT(*) AS source_total FROM ods_source_tmp;
"

echo 'OK: 临时表已创建'

# ---- 3. 动态分区插入 ODS 表 ----
echo ''
echo '--- Step 3: 动态分区加载（约110万条）---'

hive -e "
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.max.dynamic.partitions = 50000;
SET hive.exec.max.dynamic.partitions.pernode = 50000;
SET mapreduce.map.memory.mb = 2048;
SET mapreduce.reduce.memory.mb = 2048;

USE ecdw;

INSERT OVERWRITE TABLE ods_order PARTITION(dt, hr)
SELECT
    order_id,
    user_id,
    product_id,
    amount,
    create_time,
    status,
    SUBSTR(create_time, 1, 10) AS dt,
    CAST(SUBSTR(create_time, 12, 2) AS INT) AS hr
FROM ods_source_tmp
WHERE create_time IS NOT NULL
  AND create_time != '';
"

echo 'OK: 数据加载完成'

# ---- 4. 清理临时表 ----
echo ''
echo '--- Step 4: 清理临时表 ---'
hive -e "USE ecdw; DROP TABLE IF EXISTS ods_source_tmp;"

# ---- 5. 验证 ----
echo ''
echo '--- Step 5: 验证 ---'

hive -e "
USE ecdw;

-- 总记录数
SELECT '总记录数' AS metric, CAST(COUNT(*) AS STRING) AS value FROM ods_order;

-- 分区数
SELECT '分区数' AS metric, CAST(COUNT(DISTINCT dt, hr) AS STRING) AS value FROM ods_order;

-- 年份分布
SELECT SUBSTR(dt, 1, 4) AS year, COUNT(*) AS cnt
FROM ods_order GROUP BY SUBSTR(dt, 1, 4) ORDER BY year;

-- 状态分布
SELECT status,
    CASE status
        WHEN 0 THEN '待支付'
        WHEN 1 THEN '已支付'
        WHEN 2 THEN '已发货'
        WHEN 3 THEN '已完成'
        WHEN 4 THEN '主动取消'
        WHEN 5 THEN '申请退款'
        WHEN 6 THEN '申请退货'
        WHEN 7 THEN '退货中'
        WHEN 8 THEN '已退款'
        ELSE '未知'
    END AS status_name,
    COUNT(*) AS cnt
FROM ods_order
GROUP BY status ORDER BY status;

-- 抽样大促日
SELECT '2023-11-11 前5条订单' AS info;
SELECT * FROM ods_order WHERE dt='2023-11-11' AND hr=10 LIMIT 5;
"

echo ''
echo '========================================'
echo '阶段1 ODS 层构建完成！'
echo '========================================'
