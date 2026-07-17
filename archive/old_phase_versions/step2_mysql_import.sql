DROP TABLE IF EXISTS dws_hourly_sales;
CREATE TABLE dws_hourly_sales (
    hour VARCHAR(16) NOT NULL PRIMARY KEY,
    total_sales DECIMAL(12,2) NOT NULL DEFAULT 0,
    total_orders INT NOT NULL DEFAULT 0,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

LOAD DATA INFILE '/var/lib/mysql-files/sales.tsv'
INTO TABLE dws_hourly_sales
FIELDS TERMINATED BY '\t'
(hour, total_sales, total_orders, window_start, window_end);

DROP TABLE IF EXISTS dws_hourly_top_products;
CREATE TABLE dws_hourly_top_products (
    hour VARCHAR(16) NOT NULL,
    product_id INT NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    sales DECIMAL(12,2) NOT NULL DEFAULT 0,
    `rank` INT NOT NULL,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    PRIMARY KEY (hour, product_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

LOAD DATA INFILE '/var/lib/mysql-files/top.tsv'
INTO TABLE dws_hourly_top_products
FIELDS TERMINATED BY '\t'
(hour, product_id, product_name, sales, `rank`, window_start, window_end);

SELECT 'dws_hourly_sales' AS tbl, COUNT(*) AS cnt FROM dws_hourly_sales
UNION ALL
SELECT 'dws_hourly_top_products', COUNT(*) FROM dws_hourly_top_products;
