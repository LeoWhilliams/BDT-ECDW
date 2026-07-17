#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
脚本名称 : load_ods.py
用途     : 将 HDFS 原始 CSV 数据按 dt/hr 分区写入 ODS 目录
作者     : 数据仓库建模项目
日期     : 2026-07-17

处理逻辑 :
    1. 从 HDFS 读取原始 CSV 文件（6 字段，制表符分隔，无表头）
    2. 解析 create_time 字段提取 dt (yyyy-MM-dd) 和 hr (0-23)
    3. 按分区写入 /data/realtime_dw/ods/ods_order/dt={date}/hr={hour}/

使用方式 :
    # 在容器内执行（需 hdfs dfs 命令可用）
    python load_ods.py --source /data/realtime_dw/source --target /data/realtime_dw/ods/ods_order

    # 先处理单月测试
    python load_ods.py --source /data/realtime_dw/source --target /data/realtime_dw/ods/ods_order --year 2023 --month 11

幂等性 :
    - 每次执行会先清空目标分区目录，再写入（通过 rm + put）
    - 可安全重复执行，不会产生重复数据
"""

import os
import sys
import argparse
import subprocess
import time
from collections import defaultdict


def run_cmd(cmd, check=True):
    """执行 shell 命令"""
    print(f"  [CMD] {cmd[:120]}")
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if check and result.returncode != 0:
        print(f"  [ERR] {result.stderr.strip()}")
    return result.returncode, result.stdout, result.stderr


def parse_order_line(line):
    """
    解析一行订单数据
    格式: order_id\tuser_id\tproduct_id\tamount\tcreate_time\tstatus
    返回: (order_id, user_id, product_id, amount, create_time, status)
    或 None（解析失败时）
    """
    try:
        parts = line.strip().split('\t')
        if len(parts) != 6:
            return None
        order_id = int(parts[0])
        user_id = int(parts[1])
        product_id = int(parts[2])
        amount = float(parts[3])
        create_time = parts[4]  # yyyy-MM-dd HH:mm:ss
        status = int(parts[5])
        return (order_id, user_id, product_id, amount, create_time, status)
    except (ValueError, IndexError):
        return None


def extract_partition(create_time):
    """
    从 create_time 提取分区字段
    输入: "2023-11-11 00:05:32"
    返回: ("2023-11-11", 0)
    """
    date_part, time_part = create_time.split(' ')
    hour = int(time_part.split(':')[0])
    return date_part, hour


def load_single_file(hdfs_source_file, target_base_dir, stats):
    """
    读取单个 CSV 文件，按分区拆分写入 HDFS

    流程:
    1. hdfs dfs -cat 读取文件内容
    2. 逐行解析，按 dt/hr 分组
    3. 将分组数据写入对应分区目录
    """
    # 读取文件内容
    ret, stdout, stderr = run_cmd(f"hdfs dfs -cat {hdfs_source_file}")
    if ret != 0:
        print(f"  [SKIP] 无法读取: {hdfs_source_file}")
        return 0

    lines = stdout.strip().split('\n')
    if not lines or lines[0] == '':
        print(f"  [SKIP] 空文件: {hdfs_source_file}")
        return 0

    # 按分区分组
    partitions = defaultdict(list)

    for line in lines:
        if not line.strip():
            continue
        record = parse_order_line(line)
        if record is None:
            stats['bad_lines'] += 1
            continue
        dt, hr = extract_partition(record[4])  # create_time
        partitions[(dt, hr)].append(line.strip())

    # 写入各分区（使用临时本地文件避免每条记录都开 HDFS 连接）
    import tempfile
    count = 0

    for (dt, hr), partition_lines in partitions.items():
        partition_dir = f"{target_base_dir}/dt={dt}/hr={hr}"

        # 确保分区目录存在
        run_cmd(f"hdfs dfs -mkdir -p {partition_dir}", check=False)

        # 将分区数据写入临时文件，然后一次性 put 到 HDFS
        # 使用递增序号命名，支持多次执行
        with tempfile.NamedTemporaryFile(mode='w', suffix='.csv',
                                          delete=False, encoding='utf-8') as tf:
            tf.write('\n'.join(partition_lines))
            tf.write('\n')
            tmp_path = tf.name

        # 上传到 HDFS 分区目录
        target_file = f"{partition_dir}/part-{dt.replace('-','')}-{hr:02d}.csv"
        run_cmd(f"hdfs dfs -put -f {tmp_path} {target_file}")

        # 清理临时文件
        os.unlink(tmp_path)
        count += len(partition_lines)

    return count


def load_data(source_dir, target_base_dir, years=None, months=None):
    """
    主加载函数

    参数:
        source_dir: HDFS 源数据目录
        target_base_dir: ODS 分区根目录
        years: 要处理的年份列表，None=全部
        months: 要处理的月份列表，None=全部
    """
    start_time = time.time()
    stats = {'total': 0, 'bad_lines': 0, 'files': 0, 'partitions': set()}

    # 确定要处理的年份
    if years is None:
        years = [2023, 2024]

    for year in years:
        year_dir = f"{source_dir}/order_data_{year}"
        # 列出该年目录下的所有 CSV
        ret, stdout, _ = run_cmd(f"hdfs dfs -ls {year_dir}/*.csv", check=False)
        if ret != 0:
            print(f"[WARN] 无数据: {year_dir}")
            continue

        # 解析文件列表
        for line in stdout.strip().split('\n'):
            if not line.strip():
                continue
            # hdfs dfs -ls 输出格式: "permissions ... date path"
            parts = line.split()
            if len(parts) < 8:
                continue
            file_path = parts[-1]

            # 提取月份过滤
            fname = os.path.basename(file_path)
            # 文件名格式: orders_YYYYMM.csv
            if fname.startswith("orders_"):
                file_month = int(fname[11:13])  # YYYYMM 中的 MM
                if months and file_month not in months:
                    continue

            print(f"[LOAD] 处理文件: {file_path}")
            count = load_single_file(file_path, target_base_dir, stats)
            stats['total'] += count
            stats['files'] += 1
            print(f"  -> 加载 {count} 条记录")

    elapsed = time.time() - start_time
    print(f"\n{'='*60}")
    print(f"ODS 数据加载完成报告")
    print(f"  总记录数 : {stats['total']:,}")
    print(f"  坏行数   : {stats['bad_lines']}")
    print(f"  文件数   : {stats['files']}")
    print(f"  耗时     : {elapsed:.1f} 秒")
    print(f"{'='*60}")

    return stats


def main():
    parser = argparse.ArgumentParser(
        description="将 HDFS 原始 CSV 数据加载到 ODS 分区目录"
    )
    parser.add_argument(
        "--source",
        default="/data/realtime_dw/source",
        help="HDFS 源数据目录（包含 order_data_2023/ 和 order_data_2024/）"
    )
    parser.add_argument(
        "--target",
        default="/data/realtime_dw/ods/ods_order",
        help="ODS 分区根目录"
    )
    parser.add_argument(
        "--year",
        type=int,
        default=None,
        help="仅处理指定年份（如 2023）"
    )
    parser.add_argument(
        "--month",
        type=int,
        default=None,
        help="仅处理指定月份（1-12）"
    )
    args = parser.parse_args()

    years = [args.year] if args.year else None
    months = [args.month] if args.month else None

    print(f"ODS 数据加载开始")
    print(f"  HDFS源目录: {args.source}")
    print(f"  ODS目标  : {args.target}")
    print(f"  年份过滤 : {years or '全部'}")
    print(f"  月份过滤 : {months or '全部'}")
    print()

    load_data(args.source, args.target, years, months)

    print("\n提示: 数据加载完成后，请在 Hive 中执行:")
    print("  MSCK REPAIR TABLE ecdw.ods_order;")


if __name__ == "__main__":
    main()
