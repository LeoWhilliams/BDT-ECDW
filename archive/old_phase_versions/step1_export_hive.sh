#!/bin/bash
export LC_ALL=C
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

echo 'Exporting DWS data...'

# sales
hive -S -e "
USE ecdw;
INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_export_sales'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT hour, total_sales, total_orders, window_start, window_end
FROM dws_hourly_sales;
" 2>/dev/null

cat /tmp/hive_export_sales/* > /tmp/sales.tsv 2>/dev/null
CNT=$(wc -l < /tmp/sales.tsv 2>/dev/null)
echo "sales.tsv: ${CNT} rows"

# top
hive -S -e "
USE ecdw;
INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_export_top'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT hour, product_id, product_name, sales, rank, window_start, window_end
FROM dws_hourly_top_products;
" 2>/dev/null

cat /tmp/hive_export_top/* > /tmp/top.tsv 2>/dev/null
CNT=$(wc -l < /tmp/top.tsv 2>/dev/null)
echo "top.tsv: ${CNT} rows"

echo 'EXPORT DONE'
