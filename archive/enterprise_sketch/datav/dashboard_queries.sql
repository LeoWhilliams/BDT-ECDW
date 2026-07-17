# ============================================================
# ClickHouse → DataV/Grafana 大屏查询 SQL
# ============================================================

-- ============================================================
-- 1. KPI 指标卡 (自动刷新，每次查最新)
-- ============================================================
-- 总销售额
SELECT formatReadableQuantity(sum(total_sales)) AS total_sales_fmt
FROM dw_realtime.dws_hourly_sales FINAL;

-- 总订单量
SELECT formatReadableQuantity(sum(total_orders))
FROM dw_realtime.dws_hourly_sales FINAL;

-- 平均客单价
SELECT round(sum(total_sales) / sum(total_orders), 0) AS avg_value
FROM dw_realtime.dws_hourly_sales FINAL;

-- 最近1小时数据 (实时感)
SELECT
    hour,
    total_sales,
    total_orders,
    round(total_sales / total_orders, 2) AS avg_value
FROM dw_realtime.dws_hourly_sales FINAL
ORDER BY hour DESC LIMIT 1;

-- ============================================================
-- 2. 24小时销售趋势 (折线图 — 自动更新)
-- ============================================================
SELECT
    hour,
    total_sales,
    total_orders,
    bar(total_sales, 0, 15000000, 20) AS bar  -- 终端迷你柱状图
FROM dw_realtime.dws_hourly_sales FINAL
WHERE hour >= formatDateTime(now() - INTERVAL 24 HOUR, '%Y-%m-%d %H:00')
ORDER BY hour;

-- ============================================================
-- 3. 品类实时占比 (饼图)
-- ============================================================
SELECT
    p.category,
    sum(s.sales) AS sales,
    round(sum(s.sales) * 100.0 / (SELECT sum(sales) FROM dw_realtime.dws_hourly_top_products FINAL), 1) AS pct
FROM dw_realtime.dws_hourly_top_products s FINAL
LEFT JOIN dw_realtime.product_dim p ON s.product_id = p.product_id
GROUP BY p.category
ORDER BY sales DESC;

-- ============================================================
-- 4. 实时滚动订单 (表格 — 最新20条)
-- ============================================================
SELECT
    order_id,
    user_id,
    product_name,
    amount,
    formatDateTime(create_time, '%Y-%m-%d %H:%i:%S') AS create_time_fmt,
    multiIf(status=0,'待支付',status=1,'已支付',status=2,'已发货',
            status=3,'已完成',status=5,'退款中',status=6,'退货中','售后') AS status_name
FROM dw_realtime.realtime_orders
ORDER BY ingest_time DESC
LIMIT 20;

-- ============================================================
-- 5. TOP10 商品 (柱状图)
-- ============================================================
SELECT
    product_name,
    sum(sales) AS total_sales,
    count() AS appear_hours
FROM dw_realtime.dws_hourly_top_products FINAL
GROUP BY product_name
ORDER BY total_sales DESC
LIMIT 10;

-- ============================================================
-- 6. 热力图: 周×小时 (ClickHouse 原生聚合速度)
-- ============================================================
SELECT
    toDayOfWeek(window_start) % 7 + 1 AS weekday,
    hr,
    sum(total_orders) AS orders
FROM dw_realtime.dws_hourly_sales FINAL
GROUP BY weekday, hr
ORDER BY weekday, hr;

-- ============================================================
-- 7. 大促对比 (指定日期)
-- ============================================================
SELECT
    dt,
    sum(total_sales) AS day_sales,
    sum(total_orders) AS day_orders,
    round(day_sales / day_orders, 2) AS avg_order_value
FROM dw_realtime.dws_hourly_sales FINAL
WHERE dt IN ('2023-06-18','2023-11-11','2023-12-12')
GROUP BY dt
ORDER BY day_sales DESC;

-- ============================================================
-- 8. 分钟级实时订单量趋势 (最近1小时)
-- ============================================================
SELECT
    minute,
    countMerge(order_count)    AS orders,
    sumMerge(total_sales)      AS sales,
    uniqMerge(unique_users)    AS users
FROM dw_realtime.mv_minutely_sales
WHERE minute >= now() - INTERVAL 1 HOUR
GROUP BY minute
ORDER BY minute;
