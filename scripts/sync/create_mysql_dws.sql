-- ============================================================
-- 脚本名称 : create_mysql_dws.sql
-- 用途     : 在 MySQL 中创建 DWS 层同步目标表
-- 目标环境 : tier5_stu_kf 容器 MySQL 8.0
-- 数据库   : test_db
-- 说明     : 表结构与 Hive DWS 表对应，字段类型适当转换
--           STRING -> VARCHAR, DECIMAL -> DECIMAL, TIMESTAMP -> DATETIME
-- 作者     : 数据仓库建模项目
-- 日期     : 2026-07-17
-- ============================================================

USE test_db;

-- ============================================================
-- 1. 每小时销售汇总表
-- 主键：hour（每小时一条记录）
-- ============================================================
DROP TABLE IF EXISTS dws_hourly_sales;

CREATE TABLE dws_hourly_sales (
    hour         VARCHAR(16)    NOT NULL COMMENT '小时时段，格式: yyyy-MM-dd HH:00',
    total_sales  DECIMAL(12,2)  NOT NULL DEFAULT 0.00 COMMENT '该小时总销售额',
    total_orders INT            NOT NULL DEFAULT 0 COMMENT '该小时总订单量',
    window_start DATETIME       NOT NULL COMMENT '窗口开始时间',
    window_end   DATETIME       NOT NULL COMMENT '窗口结束时间',
    PRIMARY KEY (hour)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='DWS层每小时销售汇总表（同步自Hive）';

-- ============================================================
-- 2. 每小时TOP10商品表
-- 主键：(hour, product_id) 复合主键
-- ============================================================
DROP TABLE IF EXISTS dws_hourly_top_products;

CREATE TABLE dws_hourly_top_products (
    hour         VARCHAR(16)    NOT NULL COMMENT '小时时段，格式: yyyy-MM-dd HH:00',
    product_id   INT            NOT NULL COMMENT '商品ID',
    product_name VARCHAR(200)   NOT NULL COMMENT '商品名称',
    sales        DECIMAL(12,2)  NOT NULL DEFAULT 0.00 COMMENT '该小时该商品销售额',
    `rank`       INT            NOT NULL COMMENT '销售额排名（1-10）',
    window_start DATETIME       NOT NULL COMMENT '窗口开始时间',
    window_end   DATETIME       NOT NULL COMMENT '窗口结束时间',
    PRIMARY KEY (hour, product_id),
    INDEX idx_hour (hour),
    INDEX idx_product (product_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='DWS层每小时TOP10商品表（同步自Hive）';

-- ============================================================
-- 3. 验证
-- ============================================================
SHOW TABLES LIKE 'dws_%';
DESC dws_hourly_sales;
DESC dws_hourly_top_products;
