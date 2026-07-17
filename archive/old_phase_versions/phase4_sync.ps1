# ============================================================
# 阶段4：Hive DWS -> MySQL 同步
# 执行环境：Windows PowerShell (docker host)
# ============================================================

$ErrorActionPreference = "Stop"
$TEMP_DIR = "f:\BDT-ECDW\tmp_sync"

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "阶段4：Hive -> MySQL 数据同步" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan

# ---- Step 1: Export from Hive ----
Write-Host "`n[1/5] 从 Hive 导出 DWS 数据..." -ForegroundColor Yellow

docker exec tier4_stu_client bash -c "
export LC_ALL=C; export PATH=/opt/hive/bin:/opt/hadoop/bin:\$PATH
hive -S -e \"USE ecdw; SELECT CONCAT_WS('\t', hour, total_sales, total_orders, window_start, window_end) FROM dws_hourly_sales;\" 2>/dev/null | grep -v -E 'SLF4J|JAVA_TOOL|Picked up|Logging init' > /tmp/sales.tsv
hive -S -e \"USE ecdw; SELECT CONCAT_WS('\t', hour, product_id, product_name, sales, rank, window_start, window_end) FROM dws_hourly_top_products;\" 2>/dev/null | grep -v -E 'SLF4J|JAVA_TOOL|Picked up|Logging init' > /tmp/top.tsv
echo \"sales: \$(wc -l < /tmp/sales.tsv) rows\"
echo \"top:   \$(wc -l < /tmp/top.tsv) rows\"
"

# ---- Step 2: Pull TSV to Windows ----
Write-Host "`n[2/5] 拉取 TSV 到 Windows..." -ForegroundColor Yellow
New-Item -ItemType Directory -Force -Path $TEMP_DIR | Out-Null
docker cp tier4_stu_client:/tmp/sales.tsv "$TEMP_DIR\sales.tsv"
docker cp tier4_stu_client:/tmp/top.tsv "$TEMP_DIR\top.tsv"
Write-Host "  sales.tsv: $((Get-Item "$TEMP_DIR\sales.tsv").Length) bytes"
Write-Host "  top.tsv:   $((Get-Item "$TEMP_DIR\top.tsv").Length) bytes"

# ---- Step 3: Push TSV to MySQL container ----
Write-Host "`n[3/5] 推送 TSV 到 MySQL 容器..." -ForegroundColor Yellow
docker cp "$TEMP_DIR\sales.tsv" tier5_stu_kf_mysql:/var/lib/mysql-files/sales.tsv
docker cp "$TEMP_DIR\top.tsv" tier5_stu_kf_mysql:/var/lib/mysql-files/top.tsv
Write-Host "  OK"

# ---- Step 4: MySQL create tables + import ----
Write-Host "`n[4/5] MySQL 建表 + 导入..." -ForegroundColor Yellow

docker exec tier5_stu_kf_mysql mysql -uroot -proot test_db -e "
DROP TABLE IF EXISTS dws_hourly_sales;
CREATE TABLE dws_hourly_sales (
    hour VARCHAR(16) NOT NULL PRIMARY KEY,
    total_sales DECIMAL(12,2) NOT NULL DEFAULT 0,
    total_orders INT NOT NULL DEFAULT 0,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

DROP TABLE IF EXISTS dws_hourly_top_products;
CREATE TABLE dws_hourly_top_products (
    hour VARCHAR(16) NOT NULL,
    product_id INT NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    sales DECIMAL(12,2) NOT NULL DEFAULT 0,
    \`rank\` INT NOT NULL,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    PRIMARY KEY (hour, product_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

LOAD DATA INFILE '/var/lib/mysql-files/sales.tsv'
INTO TABLE dws_hourly_sales
FIELDS TERMINATED BY '\t'
(hour, total_sales, total_orders, window_start, window_end);

LOAD DATA INFILE '/var/lib/mysql-files/top.tsv'
INTO TABLE dws_hourly_top_products
FIELDS TERMINATED BY '\t'
(hour, product_id, product_name, sales, \`rank\`, window_start, window_end);
" 2>&1 | Select-Object -Last 1

# ---- Step 5: Validate ----
Write-Host "`n[5/5] 数据校验..." -ForegroundColor Yellow

Write-Host "`n  MySQL 记录数:"
docker exec tier5_stu_kf_mysql mysql -uroot -proot test_db -e "
SELECT 'dws_hourly_sales' AS tbl, COUNT(*) AS cnt FROM dws_hourly_sales
UNION ALL
SELECT 'dws_hourly_top_products', COUNT(*) FROM dws_hourly_top_products;
" 2>&1 | Select-Object -Skip 1

Write-Host "`n  Hive 记录数:"
docker exec tier4_stu_client bash -c "
export LC_ALL=C; export PATH=/opt/hive/bin:/opt/hadoop/bin:\$PATH
hive -S -e \"
USE ecdw;
SELECT 'dws_hourly_sales' AS tbl, COUNT(*) AS cnt FROM dws_hourly_sales
UNION ALL
SELECT 'dws_hourly_top_products', COUNT(*) FROM dws_hourly_top_products;
\" 2>/dev/null | grep -v -E 'SLF4J|JAVA_TOOL|Picked up|Logging init|^$'
"

# ---- Cleanup ----
Write-Host "`n清理临时文件..." -ForegroundColor Yellow
Remove-Item -Recurse -Force $TEMP_DIR -ErrorAction SilentlyContinue
docker exec tier4_stu_client rm -f /tmp/sales.tsv /tmp/top.tsv

Write-Host "`n========================================" -ForegroundColor Green
Write-Host "阶段4 同步完成！" -ForegroundColor Green
Write-Host "========================================" -ForegroundColor Green
