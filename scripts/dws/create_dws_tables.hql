-- ============================================================
-- 脚本名称 : create_dws_tables.hql
-- 用途     : 创建 DWS 层汇总表
-- 层级     : DWS (数据仓库汇总层)
-- 存储格式 : PARQUET
-- 表清单   :
--    1. dws_hourly_sales       - 每小时销售汇总
--    2. dws_hourly_top_products - 每小时销售额TOP10商品
-- 作者     : 数据仓库建模项目
-- 日期     : 2026-07-17
-- ============================================================

USE ecdw;

-- ============================================================
-- 配置参数
-- ============================================================
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;

-- ============================================================
-- 1. 每小时销售汇总表
-- ============================================================
DROP TABLE IF EXISTS dws_hourly_sales;

CREATE TABLE IF NOT EXISTS dws_hourly_sales (
    hour          STRING         COMMENT '小时时段，格式: yyyy-MM-dd HH:00',
    total_sales   DECIMAL(12,2)  COMMENT '该小时总销售额',
    total_orders  INT            COMMENT '该小时总订单量（去重 order_id）',
    window_start  TIMESTAMP      COMMENT '窗口开始时间',
    window_end    TIMESTAMP      COMMENT '窗口结束时间'
)
COMMENT 'DWS层每小时销售汇总表'
PARTITIONED BY (dt STRING COMMENT '日期分区 yyyy-MM-dd', hr INT COMMENT '小时分区 0-23')
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');

-- ============================================================
-- 2. 每小时TOP10商品表
-- ============================================================
DROP TABLE IF EXISTS dws_hourly_top_products;

CREATE TABLE IF NOT EXISTS dws_hourly_top_products (
    hour          STRING         COMMENT '小时时段，格式: yyyy-MM-dd HH:00',
    product_id    INT            COMMENT '商品ID',
    product_name  STRING         COMMENT '商品名称',
    sales         DECIMAL(12,2)  COMMENT '该小时该商品销售额',
    rank          INT            COMMENT '销售额排名（该小时内）',
    window_start  TIMESTAMP      COMMENT '窗口开始时间',
    window_end    TIMESTAMP      COMMENT '窗口结束时间'
)
COMMENT 'DWS层每小时销售额TOP10商品'
PARTITIONED BY (dt STRING COMMENT '日期分区 yyyy-MM-dd', hr INT COMMENT '小时分区 0-23')
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');

-- ============================================================
-- 3. 验证
-- ============================================================
DESC FORMATTED dws_hourly_sales;
DESC FORMATTED dws_hourly_top_products;
