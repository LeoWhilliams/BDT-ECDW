-- ============================================================
-- 脚本名称 : create_dwd_order.hql
-- 用途     : 创建 DWD 层订单明细表
-- 层级     : DWD (数据仓库明细层)
-- 存储格式 : PARQUET (列式存储 + Snappy 压缩)
-- 分区     : dt (日期) + hr (小时)
-- 说明     : 相比 ODS 层新增 product_name 字段，过滤 status=4
-- 作者     : 数据仓库建模项目
-- 日期     : 2026-07-17
-- ============================================================

USE ecdw;

-- ============================================================
-- 配置 Hive 参数（支持动态分区和并行执行）
-- ============================================================
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.max.dynamic.partitions = 50000;
SET hive.exec.max.dynamic.partitions.pernode = 50000;
SET hive.merge.mapfiles = true;
SET hive.merge.mapredfiles = true;
SET hive.merge.size.per.task = 256000000;
SET hive.exec.parallel = true;
SET hive.exec.parallel.thread.number = 8;

-- ============================================================
-- 1. 创建 DWD 内部表
-- ============================================================
DROP TABLE IF EXISTS dwd_order;

CREATE TABLE IF NOT EXISTS dwd_order (
    order_id     INT             COMMENT '订单ID',
    user_id      INT             COMMENT '用户ID',
    product_id   INT             COMMENT '商品ID',
    product_name STRING          COMMENT '商品名称（关联维表获取）',
    amount       DECIMAL(10,2)   COMMENT '订单金额',
    create_time  STRING          COMMENT '订单创建时间 yyyy-MM-dd HH:mm:ss',
    status       INT             COMMENT '订单状态：0-8（不含4主动取消）'
)
COMMENT 'DWD层订单明细表 - 已清洗过滤，已关联商品维表'
PARTITIONED BY (dt STRING COMMENT '日期分区', hr INT COMMENT '小时分区')
STORED AS PARQUET
TBLPROPERTIES (
    'comment' = 'DWD层订单明细宽表，从ODS清洗+维度关联后生成',
    'parquet.compression' = 'SNAPPY'
);

-- ============================================================
-- 2. 验证表结构
-- ============================================================
DESC FORMATTED dwd_order;
