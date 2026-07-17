#!/bin/bash
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

echo '=== 1. HDFS 文件清单 ==='
hdfs dfs -ls /data/realtime_dw/source/
echo ''
hdfs dfs -ls /data/realtime_dw/source/order_data_2023/ | wc -l
echo '个文件在 order_data_2023/'

echo ''
echo '=== 2. 检查原始CSV是否可读 ==='
hdfs dfs -cat /data/realtime_dw/source/order_data_2023/orders_202311.csv 2>/dev/null | head -3

echo ''
echo '=== 3. 重建临时表（仅指向一个子目录） ==='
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
LOCATION '/data/realtime_dw/source/order_data_2023';
SELECT COUNT(*) AS cnt FROM ods_source_tmp;
"

echo ''
echo '=== 4. 抽样查看 ==='
hive -e "
USE ecdw;
SELECT * FROM ods_source_tmp LIMIT 5;
"
