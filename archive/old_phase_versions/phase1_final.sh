#!/bin/bash
export LC_ALL=C
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

echo 'ODS: 创建内部PARQUET分区表 + 分区写入'

hive -S -e "
USE ecdw;
DROP TABLE IF EXISTS ods_order;
CREATE TABLE ods_order (
    order_id INT, user_id INT, product_id INT,
    amount DECIMAL(10,2), create_time STRING, status INT
) PARTITIONED BY (dt STRING, hr INT) STORED AS PARQUET;
" 2>/dev/null

echo '  表已创建. 开始分区INSERT (110万行)...'

hive -S -e "
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.max.dynamic.partitions = 50000;
SET hive.exec.max.dynamic.partitions.pernode = 50000;
SET hive.optimize.sort.dynamic.partition = true;
SET mapreduce.map.memory.mb = 2048;
SET mapreduce.reduce.memory.mb = 2048;

USE ecdw;

INSERT OVERWRITE TABLE ods_order PARTITION(dt, hr)
SELECT order_id, user_id, product_id, amount, create_time, status,
       SUBSTR(create_time, 1, 10) AS dt,
       CAST(SUBSTR(create_time, 12, 2) AS INT) AS hr
FROM ods_staging
WHERE create_time IS NOT NULL AND create_time != ''
DISTRIBUTE BY dt, hr;
" 2>/dev/null

if [ $? -eq 0 ]; then
    echo '  INSERT 完成!'
    hive -S -e "USE ecdw; DROP TABLE IF EXISTS ods_staging;" 2>/dev/null
else
    echo '  INSERT 失败, 保留暂存表'
    exit 1
fi

echo ''
echo '=== 验证 ==='
hive -S -e "
USE ecdw;
SELECT '总记录数' AS m, CAST(COUNT(*) AS STRING) AS v FROM ods_order;
SELECT SUBSTR(dt,1,4) year, COUNT(*) cnt FROM ods_order GROUP BY SUBSTR(dt,1,4);
SELECT status, COUNT(*) cnt FROM ods_order GROUP BY status ORDER BY status;
" 2>/dev/null

echo ''
echo '=== 大促日 2023-11-11 TOP5 ==='
hive -S -e "
SELECT dt, hr, COUNT(*) orders, CAST(SUM(amount) AS DECIMAL(12,2)) sales
FROM ecdw.ods_order WHERE dt='2023-11-11'
GROUP BY dt, hr ORDER BY sales DESC LIMIT 5;
" 2>/dev/null

echo ''
echo '=== 分区数 ==='
hive -S -e "USE ecdw; SHOW PARTITIONS ods_order;" 2>/dev/null | wc -l | xargs echo '分区数:'

echo 'DONE'
