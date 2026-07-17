-- ============================================================
-- 脚本名称 : setup_mysql_product.sql
-- 用途     : 在 MySQL 中创建商品维度表并导入数据
-- 目标环境 : tier5_stu_kf 容器 MySQL 8.0
-- 数据库   : test_db
-- 作者     : 数据仓库建模项目
-- 日期     : 2026-07-17
-- ============================================================

-- 1. 使用目标数据库
USE test_db;

-- 2. 创建商品维度表
-- 注意：如已存在则先删除重建
DROP TABLE IF EXISTS product;

CREATE TABLE product (
    product_id   INT            NOT NULL COMMENT '商品ID（主键）',
    product_name VARCHAR(200)   NOT NULL COMMENT '商品名称',
    price        DECIMAL(10,2)  NOT NULL COMMENT '商品单价',
    category     VARCHAR(50)    NOT NULL COMMENT '商品品类',
    PRIMARY KEY (product_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='商品维度表 - 数据来源 product_dimension.csv';

-- 3. 验证表结构
DESC product;

-- 4. 加载数据（需根据实际文件路径调整）
-- 方式一：使用 LOAD DATA INFILE（如果 CSV 在 MySQL 容器内）
-- LOAD DATA INFILE '/path/to/product_dimension.csv'
-- INTO TABLE product
-- FIELDS TERMINATED BY '\t'
-- LINES TERMINATED BY '\n'
-- (product_id, product_name, price, category);

-- 方式二：使用 Python 脚本导入（推荐，见 scripts/utils/import_product_to_mysql.py）

-- 5. 验证数据
-- SELECT COUNT(*) FROM product;                    -- 预期: 200
-- SELECT * FROM product LIMIT 10;
-- SELECT category, COUNT(*) as cnt FROM product GROUP BY category ORDER BY cnt DESC;
