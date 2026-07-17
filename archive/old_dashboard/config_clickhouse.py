# dashboard/config_clickhouse.py
# ClickHouse 连接配置（企业标准方案）

CLICKHOUSE_CONFIG = {
    "host": "localhost",
    "port": 8124,           # HTTP 接口
    "user": "default",
    "password": "",
    "database": "ecdw",
}

# MySQL 保留作为备用
MYSQL_CONFIG = {
    "host": "localhost",
    "port": 3307,
    "user": "root",
    "password": "root",
    "database": "test_db",
    "charset": "utf8mb4",
}
