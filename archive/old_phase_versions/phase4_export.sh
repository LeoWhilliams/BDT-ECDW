#!/bin/bash
export LC_ALL=C
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

echo '=== 导出 DWS 数据到 TSV ==='

hive -S -e "USE ecdw; SELECT CONCAT_WS('\t', hour, total_sales, total_orders, window_start, window_end) FROM dws_hourly_sales;" 2>/dev/null | grep -v -E 'SLF4J|JAVA_TOOL|Picked up|Logging init' > /tmp/sales.tsv
echo "sales.tsv: $(wc -l < /tmp/sales.tsv) 行"

hive -S -e "USE ecdw; SELECT CONCAT_WS('\t', hour, product_id, product_name, sales, rank, window_start, window_end) FROM dws_hourly_top_products;" 2>/dev/null | grep -v -E 'SLF4J|JAVA_TOOL|Picked up|Logging init' > /tmp/top.tsv
echo "top.tsv: $(wc -l < /tmp/top.tsv) 行"

echo 'EXPORT DONE'
