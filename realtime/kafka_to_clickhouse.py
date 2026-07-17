"""
Kafka 消费者：realtime_orders → ClickHouse
批量消费，定时写入 ClickHouse
"""
import json, time, requests, threading
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = "localhost:9093"
CLICKHOUSE_URL = "http://localhost:8124"
CLICKHOUSE_AUTH = ("default", "clickhouse")

def create_tables():
    """创建 ClickHouse 实时订单表"""
    sql = """
    CREATE TABLE IF NOT EXISTS ecdw.realtime_orders (
        order_id    UInt64,
        user_id     UInt32,
        product_id  UInt32,
        amount      Decimal(10,2),
        create_time DateTime,
        status      UInt8,
        category    String,
        ingest_time DateTime DEFAULT now()
    ) ENGINE = MergeTree()
    ORDER BY (create_time)
    PARTITION BY toYYYYMM(create_time);
    """
    r = requests.post(CLICKHOUSE_URL, data=sql, auth=CLICKHOUSE_AUTH)
    if r.status_code != 200:
        print(f"[CK] 建表错误: {r.text}")

def clickhouse_insert(rows):
    if not rows:
        return
    # JSONEachRow 格式写入
    data = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
    r = requests.post(
        f"{CLICKHOUSE_URL}/?query=INSERT INTO ecdw.realtime_orders FORMAT JSONEachRow",
        data=data.encode(),
        headers={"Content-Type": "text/plain"},
        auth=CLICKHOUSE_AUTH,
    )
    if r.status_code != 200:
        print(f"[CK] 写入错误: {r.text[:200]}")

def main():
    print("[CK] 创建表...")
    create_tables()

    print(f"[CK] 连接 Kafka: {KAFKA_BOOTSTRAP}")
    consumer = KafkaConsumer(
        "realtime_orders",
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda v: json.loads(v.decode()),
        auto_offset_reset="earliest",
        group_id="clickhouse_sink_v2",
        max_poll_records=500,
    )

    print("[CK] 开始消费 (Ctrl+C 停止)")
    buffer = []
    last_flush = time.time()
    total = 0
    try:
        for msg in consumer:
            buffer.append(msg.value)
            now = time.time()
            if len(buffer) >= 200 or (buffer and now - last_flush > 1.0):
                clickhouse_insert(buffer)
                total += len(buffer)
                buffer = []
                last_flush = now
                print(f"  [{time.strftime('%H:%M:%S')}] 写入 {len(buffer)+len(batch) if False else total} 条, 最新: {msg.value['create_time']}")
                if total % 1000 == 0:
                    print(f"  [{time.strftime('%H:%M:%S')}] ClickHouse 已写入 {total} 条")
    except KeyboardInterrupt:
        clickhouse_insert(buffer)  # 写入剩余
        print(f"\n[CK] 停止. 共写入 {total + len(buffer)} 条")
        consumer.close()

if __name__ == "__main__":
    main()
