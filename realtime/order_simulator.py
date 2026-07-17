"""
实时订单模拟器
基于历史数据分布生成仿真订单 → 写入 Kafka
"""
import json, time, random, datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

try:
    from kafka.errors import NoBrokersAvailable
except ImportError:
    NoBrokersAvailable = KafkaError

KAFKA_BOOTSTRAP = "localhost:9093"

# ---- 历史数据分布参数 ----
PRODUCTS = list(range(1, 201))
USERS = list(range(1, 60001))
CATEGORY_PRICES = {
    "电子产品": (99, 19999), "服饰鞋包": (59, 2999),
    "食品饮料": (9, 999), "家居家电": (99, 9999),
    "美妆护肤": (29, 1999), "图书文创": (9, 599),
}
CATEGORY_WEIGHTS = [0.20, 0.25, 0.15, 0.15, 0.15, 0.10]
STATUS_WEIGHTS = [0.18, 0.03, 0.03, 0.60, 0.05, 0.02, 0.03, 0.01, 0.05]
HOUR_WEIGHTS = [0.02]*6 + [0.05]*4 + [0.10]*4 + [0.07]*4 + [0.08]*4 + [0.02]*2

def gen_order(ts=None):
    if ts is None:
        ts = datetime.datetime.now()
    product_id = random.choices(PRODUCTS, k=1)[0]
    user_id = random.choices(USERS, k=1)[0]
    cat = random.choices(list(CATEGORY_PRICES.keys()), weights=CATEGORY_WEIGHTS, k=1)[0]
    lo, hi = CATEGORY_PRICES[cat]
    amount = round(random.uniform(lo, hi) * random.uniform(0.7, 1.3), 2)
    status = random.choices(range(9), weights=STATUS_WEIGHTS, k=1)[0]
    return {
        "order_id": int(ts.timestamp() * 1_000_000) + random.randint(0, 9999),
        "user_id": user_id,
        "product_id": product_id,
        "amount": amount,
        "create_time": ts.strftime("%Y-%m-%d %H:%M:%S"),
        "status": status,
        "category": cat,
    }

def main():
    print(f"[SIM] 连接 Kafka: {KAFKA_BOOTSTRAP}")
    for attempt in range(10):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(),
                acks=0, compression_type='gzip',
            )
            break
        except NoBrokersAvailable:
            print(f"  attempt {attempt+1}/10...")
            time.sleep(3)
    else:
        print("[SIM] Kafka 不可用，退出")
        return

    print("[SIM] 开始生成实时订单 (Ctrl+C 停止)")
    order_count = 0
    start = time.time()
    try:
        while True:
            now = datetime.datetime.now()
            hr = now.hour
            # 按小时权重控制速率: 低谷2条/秒 ~ 高峰15条/秒
            weight = HOUR_WEIGHTS[hr]
            rate = max(2, int(weight * 50))
            batch = max(1, rate // 5)

            for _ in range(batch):
                order = gen_order(now)
                producer.send("realtime_orders", value=order)
                order_count += 1

            producer.flush()
            if order_count % 100 == 0:
                elapsed = time.time() - start
                print(f"  [{now.strftime('%H:%M:%S')}] 已产生 {order_count} 条, 速率 {order_count/elapsed:.0f} 条/秒")
            time.sleep(0.2)
    except KeyboardInterrupt:
        print(f"\n[SIM] 停止. 共产生 {order_count} 条订单")
        producer.close()

if __name__ == "__main__":
    main()
