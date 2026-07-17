#!/bin/bash
export LC_ALL=C
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

hq() { hive -S -e "$1" 2>/dev/null; }

echo '========================================'
echo '  阶段5：综合验证与业务查询'
echo '========================================'

echo ''
echo '========================================'
echo '一、数据全链路一致性'
echo '========================================'

# ODS vs DWD
echo ''
echo '[1] ODS vs DWD 行数对比:'
ODS=$(hq "USE ecdw; SELECT COUNT(*) FROM ods_order;" | tail -1)
DWD=$(hq "USE ecdw; SELECT COUNT(*) FROM dwd_order;" | tail -1)
CANCEL=$(hq "USE ecdw; SELECT COUNT(*) FROM ods_order WHERE status=4;" | tail -1)
echo "  ODS       : $ODS"
echo "  DWD       : $DWD"
echo "  status=4  : $CANCEL"
echo "  差值(ODS-DWD-status4): $((ODS - DWD - CANCEL)) (应为0)"

# DWD vs DWS
echo ''
echo '[2] DWD vs DWS 金额对比:'
DWD_SALES=$(hq "USE ecdw; SELECT CAST(SUM(amount) AS DECIMAL(14,2)) FROM dwd_order;" | tail -1)
DWS_SALES=$(hq "USE ecdw; SELECT CAST(SUM(total_sales) AS DECIMAL(14,2)) FROM dws_hourly_sales;" | tail -1)
echo "  DWD SUM(amount)      : $DWD_SALES"
echo "  DWS SUM(total_sales) : $DWS_SALES"

# 随机抽样一小时交叉验证
echo ''
echo '[3] 随机抽样验证 (2023-06-18, hr=12):'
echo '  DWD直接聚合:'
hq "USE ecdw; SELECT COUNT(DISTINCT order_id) orders, CAST(SUM(amount) AS DECIMAL(12,2)) sales FROM dwd_order WHERE dt='2023-06-18' AND hr=12;"
echo '  DWS汇总值:'
hq "USE ecdw; SELECT total_orders, total_sales FROM dws_hourly_sales WHERE dt='2023-06-18' AND hr=12;"

echo ''
echo '========================================'
echo '二、业务场景分析'
echo '========================================'

echo ''
echo '--- 场景1：销售监控 ---'
echo '2023年双11当天每小时销售额趋势:'
hq "USE ecdw; SELECT hour, total_sales, total_orders FROM dws_hourly_sales WHERE dt='2023-11-11' ORDER BY hr;"

echo ''
echo '--- 场景2：TOP10商品 ---'
echo '2023-11-11 销售额最高时段的TOP10:'
BEST_HR=$(hq "USE ecdw; SELECT hour FROM dws_hourly_sales WHERE dt='2023-11-11' ORDER BY total_sales DESC LIMIT 1;" | tail -1)
hq "USE ecdw; SELECT rank, product_id, product_name, sales FROM dws_hourly_top_products WHERE hour='${BEST_HR}' ORDER BY rank;"

echo ''
echo '--- 场景3：大促评估 ---'
echo '618 vs 双11 vs 平日 日均销售额对比:'
hq "USE ecdw;
SELECT '2023-06-18 618' AS event, dt, CAST(SUM(total_sales) AS DECIMAL(14,2)) AS day_sales, SUM(total_orders) AS day_orders FROM dws_hourly_sales WHERE dt='2023-06-18' GROUP BY dt
UNION ALL
SELECT '2023-11-11 双11', dt, CAST(SUM(total_sales) AS DECIMAL(14,2)), SUM(total_orders) FROM dws_hourly_sales WHERE dt='2023-11-11' GROUP BY dt
UNION ALL
SELECT '2023-12-12 双12', dt, CAST(SUM(total_sales) AS DECIMAL(14,2)), SUM(total_orders) FROM dws_hourly_sales WHERE dt='2023-12-12' GROUP BY dt
UNION ALL
SELECT '平日(1月15)', dt, CAST(SUM(total_sales) AS DECIMAL(14,2)), SUM(total_orders) FROM dws_hourly_sales WHERE dt='2023-01-15' GROUP BY dt
ORDER BY event;"

echo ''
echo '--- 场景4：品类分析 ---'
echo '各品类销售额占比 (基于DWD+dim_product):'
hq "USE ecdw;
SELECT p.category, COUNT(DISTINCT o.order_id) AS orders,
       CAST(SUM(o.amount) AS DECIMAL(14,2)) AS sales
FROM dwd_order o JOIN dim_product p ON o.product_id = p.product_id
GROUP BY p.category ORDER BY sales DESC;"

echo ''
echo '--- 场景5：售后分析 ---'
echo '整体退款/退货率:'
hq "USE ecdw;
SELECT
  CASE WHEN status IN (0,1,2,3) THEN '正向订单'
       WHEN status IN (5,6,7,8) THEN '售后订单'
  END AS order_type,
  COUNT(*) AS cnt,
  ROUND(COUNT(*)*100.0/(SELECT COUNT(*) FROM dwd_order), 2) AS pct
FROM dwd_order
GROUP BY CASE WHEN status IN (0,1,2,3) THEN '正向订单'
              WHEN status IN (5,6,7,8) THEN '售后订单' END;"

echo ''
echo '========================================'
echo '三、MySQL 验证 (需单独查询)'
echo '========================================'
echo '在MySQL中执行:'
echo '  SELECT COUNT(*) FROM dws_hourly_sales;                -- 预期: 17544'
echo '  SELECT COUNT(*) FROM dws_hourly_top_products;         -- 预期: 175192'
echo '  SELECT SUM(total_sales) FROM dws_hourly_sales;        -- 应与Hive一致'

echo ''
echo '========================================'
echo '验证完成！'
echo '========================================'
