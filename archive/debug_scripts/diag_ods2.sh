#!/bin/bash
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

echo '=== 1. 获取 HDFS 默认FS ==='
hdfs getconf -confKey fs.defaultFS

echo ''
echo '=== 2. 检查 namenode 连通 ==='
hdfs dfs -ls hdfs://namenode:9000/data/realtime_dw/source/ 2>&1 | head -5

echo ''
echo '=== 3. 尝试用完整 URI 创建临时表 ==='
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
LOCATION 'hdfs://namenode:9000/data/realtime_dw/source/order_data_2023';

SELECT COUNT(*) AS cnt FROM ods_source_tmp;
"

echo ''
echo '=== 4. 抽样 ==='
hive -e "USE ecdw; SELECT * FROM ods_source_tmp LIMIT 3;"
