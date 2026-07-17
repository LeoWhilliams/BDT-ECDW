#!/usr/bin/env python3
"""
Kafka 历史数据回放脚本
从 Hive DWD 按时间顺序读取订单数据，写入 Kafka，模拟实时订单流

使用方式:
  python3 replay_orders.py --speed 1000  # 每秒1000条 (可调)

原理:
  读取所有DWD订单 → 按create_time排序 → 逐条/批量写入Kafka topic
  speed参数控制回放速度 (条/秒)
"""
import sys
import time
import json
import argparse
from datetime import datetime

# Kafka producer (容器内已有Confluent Kafka)
from confluent_kafka import Producer

# ---- Hive 数据读取 (通过 PyHive 或直接 HDFS/cat) ----
# 本脚本假设已在容器内，使用 Hive 导出 CSV 后用 Python 读取
# 更简单的方式：直接读取 Hive 导出文件

KAFKA_BROKER = "tier5_stu_kf_kafka:9092"
TOPIC = "order_stream"


def delivery_report(err, msg):
    if err:
        print(f"  [ERR] {err}", file=sys.stderr)


def produce_orders(csv_path: str, speed: int):
    """逐行读取 CSV 并发送到 Kafka"""
    producer = Producer({"bootstrap.servers": KAFKA_BROKER})

    with open(csv_path, "r") as f:
        total = 0
        start_time = time.time()
        batch = []

        for line in f:
            parts = line.strip().split("\t")
            if len(parts) < 9:
                continue

            order = {
                "order_id": int(parts[0]),
                "user_id": int(parts[1]),
                "product_id": int(parts[2]),
                "product_name": parts[3],
                "amount": float(parts[4]),
                "create_time": parts[5],
                "status": int(parts[6]),
                "dt": parts[7],
                "hr": int(parts[8]),
                "event_time": parts[5],  # Flink watermark 用
            }

            producer.produce(
                TOPIC,
                key=str(order["order_id"]),
                value=json.dumps(order, ensure_ascii=False),
                callback=delivery_report,
            )

            total += 1
            if total % speed == 0:
                producer.flush()
                elapsed = time.time() - start_time
                print(
                    f"\r  已发送 {total:>8} 条 | "
                    f"{total / elapsed:.0f} 条/秒",
                    end="",
                )
                time.sleep(1)  # 控制速率

        producer.flush()

    elapsed = time.time() - start_time
    print(f"\n\n回放完成: {total} 条, 耗时 {elapsed:.1f} 秒, 速率 {total/elapsed:.0f} 条/秒")


def main():
    parser = argparse.ArgumentParser(description="历史订单数据 Kafka 回放")
    parser.add_argument("--csv", required=True, help="DWD 订单导出文件路径")
    parser.add_argument("--speed", type=int, default=1000, help="回放速率 (条/秒)")
    parser.add_argument("--broker", default=KAFKA_BROKER, help="Kafka broker 地址")
    args = parser.parse_args()

    print(f"订单数据回放 Kafka")
    print(f"  CSV  : {args.csv}")
    print(f"  Broker: {args.broker}")
    print(f"  Topic : {TOPIC}")
    print(f"  速率  : {args.speed} 条/秒")
    print()

    produce_orders(args.csv, args.speed)


if __name__ == "__main__":
    main()
