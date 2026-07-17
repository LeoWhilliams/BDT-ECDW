#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
脚本名称 : upload_data.py
用途     : 将本地 CSV 原始数据上传到 HDFS
作者     : 数据仓库建模项目
日期     : 2026-07-17

使用方式 :
    python upload_data.py --local-dir /path/to/data --hdfs-dir /data/realtime_dw/source

前置条件 :
    - HDFS 客户端已配置（hdfs dfs 命令可用）
    - 本地数据文件存在
"""

import os
import sys
import argparse
import subprocess
import time


def run_hdfs_cmd(cmd, dry_run=False):
    """执行 HDFS 命令并输出结果"""
    if dry_run:
        print(f"[DRY RUN] {cmd}")
        return 0, ""
    print(f"[EXEC] {cmd}")
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"[ERROR] {result.stderr}")
    else:
        print(f"[OK] {result.stdout.strip()}")
    return result.returncode, result.stdout


def upload_data(local_dir, hdfs_base_dir, dry_run=False):
    """
    上传本地 CSV 数据到 HDFS

    目录结构:
        HDFS: {hdfs_base_dir}/
              ├── product_dimension.csv
              ├── order_data_2023/
              │   ├── orders_202301.csv
              │   └── ...
              └── order_data_2024/
                  ├── orders_202401.csv
                  └── ...
    """
    start_time = time.time()
    file_count = 0
    failed_files = []

    # 1. 确保 HDFS 基础目录存在
    ret, _ = run_hdfs_cmd(f"hdfs dfs -mkdir -p {hdfs_base_dir}", dry_run)
    if ret != 0:
        print("[FATAL] 无法创建 HDFS 基础目录，请检查 HDFS 连接")
        return False

    # 2. 上传 product_dimension.csv
    local_product = os.path.join(local_dir, "product_dimension.csv")
    if os.path.exists(local_product):
        ret, _ = run_hdfs_cmd(
            f"hdfs dfs -put -f \"{local_product}\" {hdfs_base_dir}/product_dimension.csv",
            dry_run
        )
        if ret == 0:
            file_count += 1
        else:
            failed_files.append(local_product)

    # 3. 上传订单数据（2023 + 2024）
    for year in [2023, 2024]:
        year_dir = os.path.join(local_dir, f"order_data_{year}")
        if not os.path.exists(year_dir):
            print(f"[WARN] 目录不存在: {year_dir}，跳过")
            continue

        hdfs_year_dir = f"{hdfs_base_dir}/order_data_{year}"
        run_hdfs_cmd(f"hdfs dfs -mkdir -p {hdfs_year_dir}", dry_run)

        for fname in sorted(os.listdir(year_dir)):
            if not fname.endswith(".csv"):
                continue
            local_path = os.path.join(year_dir, fname)
            ret, _ = run_hdfs_cmd(
                f"hdfs dfs -put -f \"{local_path}\" {hdfs_year_dir}/{fname}",
                dry_run
            )
            if ret == 0:
                file_count += 1
            else:
                failed_files.append(local_path)

    # 4. 汇总报告
    elapsed = time.time() - start_time
    print(f"\n{'='*60}")
    print(f"上传完成 | 成功: {file_count} 个文件 | 失败: {len(failed_files)} 个")
    print(f"耗时: {elapsed:.1f} 秒")
    if failed_files:
        print("失败文件列表:")
        for f in failed_files:
            print(f"  - {f}")
    print(f"{'='*60}")

    return len(failed_files) == 0


def main():
    parser = argparse.ArgumentParser(description="上传 CSV 原始数据到 HDFS")
    parser.add_argument(
        "--local-dir",
        default="/data/realtime_dw/data",
        help="本地 CSV 数据目录（容器内路径）"
    )
    parser.add_argument(
        "--hdfs-dir",
        default="/data/realtime_dw/source",
        help="HDFS 目标目录"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="仅打印命令，不实际执行"
    )
    args = parser.parse_args()

    print(f"数据上传任务开始")
    print(f"  本地目录: {args.local_dir}")
    print(f"  HDFS目录: {args.hdfs_dir}")
    print(f"  Dry Run: {args.dry_run}")
    print()

    success = upload_data(args.local_dir, args.hdfs_dir, args.dry_run)
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
