#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
脚本名称 : import_product_to_mysql.py
用途     : 将 product_dimension.csv 导入 MySQL product 表
作者     : 数据仓库建模项目
日期     : 2026-07-17

使用方式 :
    python import_product_to_mysql.py --csv /path/to/product_dimension.csv

前置条件 :
    pip install pymysql
    MySQL 容器可访问（tier5_stu_kf）
"""

import sys
import argparse
import csv

try:
    import pymysql
except ImportError:
    print("[ERROR] 请先安装 pymysql: pip install pymysql")
    sys.exit(1)


# ============================================================
# 数据库连接配置（根据实际环境调整）
# ============================================================
DB_CONFIG = {
    "host": "127.0.0.1",      # tier5_stu_kf 容器 IP，根据实际修改
    "port": 3306,
    "user": "root",
    "password": "123456",     # 根据实际修改
    "database": "test_db",
    "charset": "utf8mb4",
}


def create_table(conn):
    """创建 product 表（如已存在则跳过）"""
    create_sql = """
    CREATE TABLE IF NOT EXISTS product (
        product_id   INT            NOT NULL COMMENT '商品ID（主键）',
        product_name VARCHAR(200)   NOT NULL COMMENT '商品名称',
        price        DECIMAL(10,2)  NOT NULL COMMENT '商品单价',
        category     VARCHAR(50)    NOT NULL COMMENT '商品品类',
        PRIMARY KEY (product_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='商品维度表';
    """
    with conn.cursor() as cursor:
        cursor.execute(create_sql)
    conn.commit()
    print("[OK] product 表已就绪")


def import_csv(conn, csv_path):
    """导入 CSV 数据"""
    inserted = 0
    errors = 0

    # 使用 REPLACE INTO 支持重复执行（幂等）
    insert_sql = """
    REPLACE INTO product (product_id, product_name, price, category)
    VALUES (%s, %s, %s, %s)
    """

    with conn.cursor() as cursor:
        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.reader(f, delimiter='\t')
            batch = []
            for row_num, row in enumerate(reader, start=1):
                if len(row) < 4:
                    print(f"[WARN] 第{row_num}行字段不足: {row}")
                    errors += 1
                    continue
                try:
                    product_id = int(row[0])
                    product_name = row[1].strip()
                    price = float(row[2])
                    category = row[3].strip()
                    batch.append((product_id, product_name, price, category))
                except (ValueError, IndexError) as e:
                    print(f"[WARN] 第{row_num}行解析失败: {row}, 错误: {e}")
                    errors += 1
                    continue

                # 批量提交（每 50 条）
                if len(batch) >= 50:
                    cursor.executemany(insert_sql, batch)
                    inserted += len(batch)
                    batch = []

            # 提交剩余批次
            if batch:
                cursor.executemany(insert_sql, batch)
                inserted += len(batch)

    conn.commit()
    print(f"[OK] 导入完成: 成功 {inserted} 条, 跳过 {errors} 条")

    # 验证
    with conn.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM product")
        count = cursor.fetchone()[0]
        print(f"[OK] product 表当前记录数: {count} (预期: 200)")


def main():
    parser = argparse.ArgumentParser(description="导入商品维度数据到 MySQL")
    parser.add_argument(
        "--csv",
        required=True,
        help="product_dimension.csv 文件路径"
    )
    parser.add_argument(
        "--host",
        default=DB_CONFIG["host"],
        help=f"MySQL 主机地址 (默认: {DB_CONFIG['host']})"
    )
    parser.add_argument(
        "--port",
        type=int,
        default=DB_CONFIG["port"],
        help=f"MySQL 端口 (默认: {DB_CONFIG['port']})"
    )
    parser.add_argument(
        "--user",
        default=DB_CONFIG["user"],
        help="MySQL 用户名"
    )
    parser.add_argument(
        "--password",
        default=DB_CONFIG["password"],
        help="MySQL 密码"
    )
    parser.add_argument(
        "--database",
        default=DB_CONFIG["database"],
        help="目标数据库"
    )
    args = parser.parse_args()

    print(f"商品维度数据导入")
    print(f"  CSV: {args.csv}")
    print(f"  MySQL: {args.user}@{args.host}:{args.port}/{args.database}")
    print()

    try:
        conn = pymysql.connect(
            host=args.host,
            port=args.port,
            user=args.user,
            password=args.password,
            database=args.database,
            charset="utf8mb4",
        )
        print("[OK] MySQL 连接成功")

        create_table(conn)
        import_csv(conn, args.csv)

        conn.close()
        print("[OK] 任务完成")

    except pymysql.Error as e:
        print(f"[FATAL] MySQL 错误: {e}")
        sys.exit(1)
    except FileNotFoundError:
        print(f"[FATAL] 文件不存在: {args.csv}")
        sys.exit(1)


if __name__ == "__main__":
    main()
