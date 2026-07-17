# dashboard/config.py — 双数据源配置

MYSQL_CONFIG = {
    "host": "localhost", "port": 3307,
    "user": "root", "password": "root",
    "database": "test_db", "charset": "utf8mb4",
}

CLICKHOUSE_HTTP = "http://localhost:8124"
CLICKHOUSE_AUTH = ("default", "clickhouse")
