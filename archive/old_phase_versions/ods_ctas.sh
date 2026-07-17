#!/bin/bash
export LC_ALL=C
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

echo 'ODS: CTAS PARQUET (no partition)...'
hive -S -e "
USE ecdw;
DROP TABLE IF EXISTS ods_order;
CREATE TABLE ods_order STORED AS PARQUET AS
SELECT order_id, user_id, product_id, amount, create_time, status,
       SUBSTR(create_time, 1, 10) AS dt,
       CAST(SUBSTR(create_time, 12, 2) AS INT) AS hr
FROM ods_staging
WHERE create_time IS NOT NULL AND create_time != '';
" 2>/dev/null

echo 'Verifying...'
hive -S -e "
USE ecdw;
SELECT 'total' AS m, CAST(COUNT(*) AS STRING) AS v FROM ods_order
UNION ALL
SELECT '2023', CAST(COUNT(*) AS STRING) FROM ods_order WHERE dt LIKE '2023%'
UNION ALL
SELECT '2024', CAST(COUNT(*) AS STRING) FROM ods_order WHERE dt LIKE '2024%';
" 2>/dev/null

echo ''
echo 'Sample:'
hive -S -e "USE ecdw; SELECT * FROM ods_order WHERE dt='2023-11-11' LIMIT 3;" 2>/dev/null

hive -S -e "USE ecdw; DROP TABLE IF EXISTS ods_staging;" 2>/dev/null

echo ''
echo 'DONE'
