#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
脚本名称 : sync_dws_to_mysql.py
用途     : 将 Hive DWS 层数据同步到 MySQL
同步策略 : 全量同步（REPLACE INTO，支持幂等重复执行）
作者     : 数据仓库建模项目
日期     : 2026-07-17

使用方式 :
    # 全量同步（所有历史数据）
    python sync_dws_to_mysql.py

    # 仅同步某一天的数据
    python sync_dws_to_mysql.py --date 2023-11-11

    # 仅同步某张表
    python sync_dws_to_mysql.py --table dws_hourly_sales

依赖 :
    pip install pyhive pymysql thrift sasl thrift-sasl

前置条件 :
    - HiveServer2 正在运行（默认端口 10000）
    - MySQL 容器可访问
    - DWS 层数据已在 Hive 中生成

注意事项 :
    - 该脚本在容器内执行，需确保 HiveServer2 和 MySQL 网络可达
    - 如 pyhive 不可用，可改用 beeline + subprocess 方式
"""

import sys
import argparse
import time
from datetime import datetime, timedelta

# ============================================================
# 数据库连接配置（根据实际容器环境调整）
# ============================================================

# Hive 连接配置（HiveServer2）
HIVE_CONFIG = {
    "host": "localhost",       # tier4_stu 容器内 localhost
    "port": 10000,
    "database": "ecdw",
    "username": "hive",
    "auth": "NOSASL",          # 或 "CUSTOM" / "LDAP"，根据实际配置
}

# MySQL 连接配置
MYSQL_CONFIG = {
    "host": "127.0.0.1",       # tier5_stu_kf 容器 IP，根据实际修改
    "port": 3306,
    "user": "root",
    "password": "123456",
    "database": "test_db",
    "charset": "utf8mb4",
}


# ============================================================
# 方案 A：通过 PyHive + PyMySQL（推荐）
# ============================================================

def sync_via_pyhive(table_name, date_filter=None):
    """
    使用 PyHive 从 Hive 读取，PyMySQL 写入 MySQL
    """
    try:
        from pyhive import hive
        import pymysql
    except ImportError as e:
        print(f"[ERROR] 缺少依赖: {e}")
        print("  请安装: pip install pyhive pymysql thrift sasl thrift-sasl")
        return False

    # 构建查询
    if table_name == "dws_hourly_sales":
        if date_filter:
            hive_sql = f"""
                SELECT hour, total_sales, total_orders, window_start, window_end
                FROM ecdw.dws_hourly_sales
                WHERE dt = '{date_filter}'
                ORDER BY hour
            """
        else:
            hive_sql = """
                SELECT hour, total_sales, total_orders, window_start, window_end
                FROM ecdw.dws_hourly_sales
                ORDER BY hour
            """
        mysql_table = "dws_hourly_sales"
        mysql_sql = f"""REPLACE INTO {mysql_table}
            (hour, total_sales, total_orders, window_start, window_end)
            VALUES (%s, %s, %s, %s, %s)"""

    elif table_name == "dws_hourly_top_products":
        if date_filter:
            hive_sql = f"""
                SELECT hour, product_id, product_name, sales, rank, window_start, window_end
                FROM ecdw.dws_hourly_top_products
                WHERE dt = '{date_filter}'
                ORDER BY hour, rank
            """
        else:
            hive_sql = """
                SELECT hour, product_id, product_name, sales, rank, window_start, window_end
                FROM ecdw.dws_hourly_top_products
                ORDER BY hour, rank
            """
        mysql_table = "dws_hourly_top_products"
        mysql_sql = f"""REPLACE INTO {mysql_table}
            (hour, product_id, product_name, sales, `rank`, window_start, window_end)
            VALUES (%s, %s, %s, %s, %s, %s, %s)"""
    else:
        print(f"[ERROR] 未知表: {table_name}")
        return False

    print(f"[HIVE] 查询: {hive_sql[:100]}...")

    # 连接 Hive
    try:
        hive_conn = hive.connect(
            host=HIVE_CONFIG["host"],
            port=HIVE_CONFIG["port"],
            database=HIVE_CONFIG["database"],
            username=HIVE_CONFIG["username"],
            auth=HIVE_CONFIG["auth"],
        )
        cursor = hive_conn.cursor()
        cursor.execute(hive_sql)
        rows = cursor.fetchall()
        cursor.close()
        hive_conn.close()
        print(f"[HIVE] 读取 {len(rows)} 行")
    except Exception as e:
        print(f"[ERROR] Hive 查询失败: {e}")
        return False

    if not rows:
        print("[WARN] 查询结果为空，跳过同步")
        return True

    # 写入 MySQL
    try:
        mysql_conn = pymysql.connect(**MYSQL_CONFIG)
        mysql_cursor = mysql_conn.cursor()

        batch_size = 1000
        total = 0
        for i in range(0, len(rows), batch_size):
            batch = rows[i:i + batch_size]
            mysql_cursor.executemany(mysql_sql, batch)
            mysql_conn.commit()
            total += len(batch)
            print(f"  [MySQL] 已提交 {total}/{len(rows)}")

        mysql_cursor.close()
        mysql_conn.close()
        print(f"[OK] {table_name} 同步完成: {total} 行")

    except pymysql.Error as e:
        print(f"[ERROR] MySQL 写入失败: {e}")
        return False

    return True


# ============================================================
# 方案 B：通过 beeline + subprocess（备选）
# 当 PyHive 不可用时使用
# ============================================================

def sync_via_beeline(table_name, date_filter=None):
    """
    使用 beeline 命令行导出数据，再通过 Python 写入 MySQL
    """
    import subprocess
    import tempfile
    import os

    try:
        import pymysql
    except ImportError:
        print("[ERROR] 缺少 pymysql: pip install pymysql")
        return False

    # 1. 构建 beeline 查询，导出为 CSV
    if table_name == "dws_hourly_sales":
        hive_sql = "SELECT hour, total_sales, total_orders, window_start, window_end FROM ecdw.dws_hourly_sales"
        if date_filter:
            hive_sql += f" WHERE dt = '{date_filter}'"
        hive_sql += " ORDER BY hour"
        mysql_table = "dws_hourly_sales"

    elif table_name == "dws_hourly_top_products":
        hive_sql = "SELECT hour, product_id, product_name, sales, rank, window_start, window_end FROM ecdw.dws_hourly_top_products"
        if date_filter:
            hive_sql += f" WHERE dt = '{date_filter}'"
        hive_sql += " ORDER BY hour, rank"
        mysql_table = "dws_hourly_top_products"
    else:
        print(f"[ERROR] 未知表: {table_name}")
        return False

    # 2. 执行 beeline 导出
    output_file = tempfile.NamedTemporaryFile(mode='w+', suffix='.csv', delete=False, encoding='utf-8')
    output_path = output_file.name
    output_file.close()

    beeline_cmd = f"""beeline -u jdbc:hive2://{HIVE_CONFIG['host']}:{HIVE_CONFIG['port']}/ecdw \\
        -n {HIVE_CONFIG['username']} \\
        --outputformat=csv2 \\
        -e "{hive_sql}" > {output_path}"""

    print(f"[BEELINE] 执行查询...")
    result = subprocess.run(beeline_cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"[ERROR] beeline 查询失败: {result.stderr}")
        os.unlink(output_path)
        return False

    # 3. 解析 CSV 并写入 MySQL
    # ...（与方案A类似的 MySQL 写入逻辑）

    print("[WARN] beeline 方案暂未完整实现，建议优先使用 PyHive 方案")
    os.unlink(output_path)
    return True


# ============================================================
# 数据校验
# ============================================================

def verify_sync(table_name):
    """对比 Hive 和 MySQL 中某张表的记录数和总金额"""
    try:
        from pyhive import hive
        import pymysql
    except ImportError:
        print("[WARN] 无法验证（缺少依赖）")
        return

    # Hive 统计
    if table_name == "dws_hourly_sales":
        hive_sql = "SELECT COUNT(*), SUM(total_sales) FROM ecdw.dws_hourly_sales"
        mysql_sql = "SELECT COUNT(*), COALESCE(SUM(total_sales), 0) FROM dws_hourly_sales"
    else:
        hive_sql = "SELECT COUNT(*), SUM(sales) FROM ecdw.dws_hourly_top_products"
        mysql_sql = "SELECT COUNT(*), COALESCE(SUM(sales), 0) FROM dws_hourly_top_products"

    # Hive
    hive_conn = hive.connect(**HIVE_CONFIG)
    hive_cur = hive_conn.cursor()
    hive_cur.execute(hive_sql)
    hive_row = hive_cur.fetchone()
    hive_cur.close()
    hive_conn.close()

    # MySQL
    mysql_conn = pymysql.connect(**MYSQL_CONFIG)
    mysql_cur = mysql_conn.cursor()
    mysql_cur.execute(mysql_sql)
    mysql_row = mysql_cur.fetchone()
    mysql_cur.close()
    mysql_conn.close()

    print(f"\n{'='*60}")
    print(f"数据一致性校验: {table_name}")
    print(f"  {'指标':<20} {'Hive':<15} {'MySQL':<15} {'结果':<10}")
    print(f"  {'-'*60}")
    print(f"  {'记录数':<20} {hive_row[0]:<15} {mysql_row[0]:<15} {'✓' if hive_row[0] == mysql_row[0] else '✗ 不一致'}")
    print(f"  {'总金额':<20} {hive_row[1]:<15.2f} {mysql_row[1]:<15.2f} {'✓' if abs(float(hive_row[1] or 0) - float(mysql_row[1] or 0)) < 0.01 else '✗ 不一致'}")
    print(f"{'='*60}")

    return hive_row == mysql_row


# ============================================================
# 主函数
# ============================================================

def main():
    parser = argparse.ArgumentParser(description="Hive DWS → MySQL 数据同步")
    parser.add_argument(
        "--table",
        choices=["dws_hourly_sales", "dws_hourly_top_products", "all"],
        default="all",
        help="要同步的表（默认: all）"
    )
    parser.add_argument(
        "--date",
        default=None,
        help="仅同步指定日期（格式: yyyy-MM-dd）"
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="仅校验，不同步数据"
    )
    parser.add_argument(
        "--method",
        choices=["pyhive", "beeline"],
        default="pyhive",
        help="数据读取方式（默认: pyhive）"
    )
    args = parser.parse_args()

    tables = (
        ["dws_hourly_sales", "dws_hourly_top_products"]
        if args.table == "all"
        else [args.table]
    )

    start_time = time.time()
    print(f"DWS → MySQL 数据同步开始")
    print(f"  表      : {tables}")
    print(f"  日期过滤: {args.date or '全部'}")
    print(f"  方式    : {args.method}")
    print()

    all_ok = True

    for table_name in tables:
        if args.verify_only:
            verify_sync(table_name)
        else:
            if args.method == "pyhive":
                ok = sync_via_pyhive(table_name, args.date)
            else:
                ok = sync_via_beeline(table_name, args.date)

            if ok:
                verify_sync(table_name)
            else:
                all_ok = False

    elapsed = time.time() - start_time
    print(f"\n同步{'完成' if all_ok else '有错误'}, 耗时: {elapsed:.1f} 秒")

    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
