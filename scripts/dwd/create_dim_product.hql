-- ============================================================
-- 脚本名称 : create_dim_product.hql
-- 用途     : 创建 Hive 内部商品维度表，加载 product_dimension.csv
-- 层级     : 维度层 (Dimension)
-- 存储格式 : PARQUET
-- 说明     : 不使用 JDBC 外部表，而是将维度数据直接导入 Hive 内部表，
--            避免跨容器 JDBC 连接的性能和稳定性问题。
--            关联时直接用 Hive 原生 JOIN，效率更高。
-- 作者     : 数据仓库建模项目
-- 日期     : 2026-07-17
-- ============================================================

USE ecdw;

-- ============================================================
-- 1. 创建商品维度内部表
-- ============================================================
DROP TABLE IF EXISTS dim_product;

CREATE TABLE dim_product (
    product_id   INT            COMMENT '商品ID（主键）',
    product_name STRING         COMMENT '商品名称',
    price        DECIMAL(10,2)  COMMENT '商品单价',
    category     STRING         COMMENT '商品品类'
)
COMMENT '商品维度表 - 从 product_dimension.csv 导入，共200个商品'
STORED AS PARQUET
TBLPROPERTIES (
    'comment' = '商品维度数据，覆盖6大品类200种商品'
);

-- ============================================================
-- 2. 加载数据：从 HDFS 上的 product_dimension.csv 加载
--    使用 LOAD DATA 或 INSERT + 临时表方式
-- ============================================================

-- 方式：先创建一个 TEXTFILE 临时表读取 CSV，再 INSERT 到 PARQUET 表（推荐）

-- 2.1 创建临时表（TEXTFILE，制表符分隔）
CREATE TEMPORARY TABLE dim_product_tmp (
    product_id   INT,
    product_name STRING,
    price        DECIMAL(10,2),
    category     STRING
)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY '\t'
    LINES TERMINATED BY '\n'
STORED AS TEXTFILE
TBLPROPERTIES ('skip.header.line.count' = '0');  -- CSV 无表头

-- 2.2 加载 CSV 数据到临时表
LOAD DATA INPATH '/data/realtime_dw/source/product_dimension.csv'
OVERWRITE INTO TABLE dim_product_tmp;

-- 2.3 从临时表插入到 PARQUET 表（验证数据质量）
INSERT OVERWRITE TABLE dim_product
SELECT
    product_id,
    product_name,
    price,
    category
FROM dim_product_tmp
WHERE product_id IS NOT NULL;

-- ============================================================
-- 3. 验证
-- ============================================================
SELECT '商品总数' AS metric, CAST(COUNT(*) AS STRING) AS value FROM dim_product
UNION ALL
SELECT '品类数' AS metric, CAST(COUNT(DISTINCT category) AS STRING) AS value FROM dim_product;

-- 查看各品类分布
SELECT category, COUNT(*) as product_cnt, ROUND(AVG(price), 2) as avg_price
FROM dim_product
GROUP BY category
ORDER BY product_cnt DESC;

-- 查看维度表样例
SELECT * FROM dim_product LIMIT 10;
