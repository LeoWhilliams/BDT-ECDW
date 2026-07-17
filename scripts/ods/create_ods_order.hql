-- ============================================================
-- 脚本名称 : create_ods_order.hql
-- 用途     : 创建 ODS 层外部表 ods_order
-- 层级     : ODS (操作数据存储层)
-- 存储格式 : TEXTFILE，制表符分隔
-- 分区     : dt (日期 yyyy-MM-dd) + hr (小时 0-23)
-- 作者     : 数据仓库建模项目
-- 日期     : 2026-07-17
-- ============================================================

-- 创建数据库（如不存在）
CREATE DATABASE IF NOT EXISTS ecdw
COMMENT '电商数据仓库 (E-Commerce Data Warehouse)';

USE ecdw;

-- 删除旧表（如需重建时取消注释）
-- DROP TABLE IF EXISTS ods_order;

-- 创建 ODS 外部表
CREATE EXTERNAL TABLE IF NOT EXISTS ods_order (
    order_id    INT             COMMENT '订单ID',
    user_id     INT             COMMENT '用户ID',
    product_id  INT             COMMENT '商品ID',
    amount      DECIMAL(10,2)   COMMENT '订单金额',
    create_time STRING          COMMENT '订单创建时间 yyyy-MM-dd HH:mm:ss',
    status      INT             COMMENT '订单状态：0-待支付 1-已支付 2-已发货 3-已完成 4-主动取消 5-申请退款 6-申请退货 7-退货中 8-已退款'
)
PARTITIONED BY (dt STRING COMMENT '日期分区 yyyy-MM-dd', hr INT COMMENT '小时分区 0-23')
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY '\t'
    LINES TERMINATED BY '\n'
STORED AS TEXTFILE
LOCATION '/data/realtime_dw/ods/ods_order'
TBLPROPERTIES (
    'comment' = 'ODS层订单原始数据表，来源为CSV文件，按日期+小时分区存储'
);

-- 验证表结构
DESC FORMATTED ods_order;
