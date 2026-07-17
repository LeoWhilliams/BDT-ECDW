# 企业级实时数据大屏 — 架构与实施

> Flink CDC → Kafka → ClickHouse → Grafana/DataV

## 一、架构全景

```
                          ┌─────────────┐
                          │   DataV /    │
                          │   Grafana    │  ← 可视化大屏
                          └──────┬──────┘
                                 │ HTTP/JDBC 查询
                          ┌──────▼──────┐
                          │  ClickHouse  │  ← OLAP 实时分析 (毫秒级聚合)
                          └──────┬──────┘
                                 │ Flink Sink
                          ┌──────▼──────┐
                          │    Flink     │  ← 流计算引擎 (窗口聚合)
                          │  SQL / Jar   │
                          └──┬──────┬───┘
                             │      │
                    Kafka Source    Kafka Sink (可选)
                             │
                    ┌────────▼─────┐
                    │    Kafka      │  ← 消息队列 (解耦+缓冲)
                    └──────┬───────┘
                           │
              ┌────────────┼────────────┐
              │            │            │
        Flink CDC    Python模拟    业务系统
        (MySQL binlog) (历史数据回放)  (未来扩展)
```

### 容器拓扑

```
tier5_stu_kf (已有)                 新增容器
┌─────────────────────┐         ┌──────────────────┐
│ Zookeeper :2182      │         │ ClickHouse        │
│ Kafka     :9092-9093 │────────▶│ :8123 (HTTP)      │
│ Flink     :8081      │         │ :9000 (Native)    │
│ Flume     :44444     │         │ :9004 (MySQL协议) │
│ MySQL     :3306      │         └──────────────────┘
└─────────────────────┘
```

---

## 二、技术组件说明

| 组件 | 作用 | 本项目中职责 |
|------|------|-------------|
| **Kafka** | 消息队列 | 接收订单流数据，解耦生产与消费 |
| **Flink** | 流计算 | 消费Kafka订单流，做滚动窗口聚合(SUM/COUNT/TOP10) |
| **ClickHouse** | OLAP | 存储聚合结果，毫秒级大屏查询 |
| **Grafana** | 可视化 | 替代DataV的开源方案，直连ClickHouse |
| **DataV** | 可视化 | 阿里云商业大屏（可选，通过HTTP API连接） |

---

## 三、实施步骤

### Step 1: 部署 ClickHouse

```bash
docker run -d --name clickhouse \
  --network tier4_hadoop_net \
  -p 8123:8123 -p 9000:9000 -p 9004:9004 \
  -e CLICKHOUSE_DB=dw_realtime \
  -e CLICKHOUSE_USER=admin \
  -e CLICKHOUSE_PASSWORD=admin123 \
  clickhouse/clickhouse-server:latest
```

### Step 2: 创建 Kafka Topic

```bash
docker exec tier5_stu_kf_kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic order_stream --partitions 3 --replication-factor 1

docker exec tier5_stu_kf_kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic dws_hourly_agg --partitions 1 --replication-factor 1
```

### Step 3: ClickHouse 建表

```sql
-- 每小时销售汇总表 (ReplacingMergeTree 支持幂等)
CREATE TABLE dw_realtime.dws_hourly_sales (
    hour         String,
    dt           String,
    hr           Int32,
    total_sales  Decimal(14,2),
    total_orders UInt64,
    window_start DateTime,
    window_end   DateTime,
    update_time  DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(update_time)
ORDER BY hour;

-- 每小时TOP10商品表
CREATE TABLE dw_realtime.dws_hourly_top_products (
    hour         String,
    dt           String,
    hr           Int32,
    product_id   Int32,
    product_name String,
    sales        Decimal(14,2),
    rank         UInt8,
    window_start DateTime,
    window_end   DateTime,
    update_time  DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(update_time)
ORDER BY (hour, product_id);

-- 实时订单明细 (可选，用于实时大屏滚动展示)
CREATE TABLE dw_realtime.realtime_orders (
    order_id     UInt64,
    user_id      UInt32,
    product_id   UInt32,
    product_name String,
    amount       Decimal(10,2),
    create_time  DateTime,
    status       UInt8,
    dt           String,
    hr           Int32
) ENGINE = MergeTree()
ORDER BY (dt, hr, order_id);
```

### Step 4: Flink SQL 流计算任务

```sql
-- ============================================================
-- Flink Job 1: Kafka订单流 → 每小时滚动窗口聚合 → Kafka/ClickHouse
-- ============================================================

-- 1.1 定义 Kafka 源表 (订单流)
CREATE TABLE order_source (
    order_id     BIGINT,
    user_id      INT,
    product_id   INT,
    product_name STRING,
    amount       DECIMAL(10,2),
    create_time  STRING,
    status       INT,
    dt           STRING,
    hr           INT,
    event_time   TIMESTAMP(3) METADATA FROM 'timestamp',
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'order_stream',
    'properties.bootstrap.servers' = 'tier5_stu_kf_kafka:9092',
    'properties.group.id' = 'flink-order-consumer',
    'format' = 'json',
    'scan.startup.mode' = 'earliest-offset'
);

-- 1.2 每小时销售汇总
CREATE TABLE dws_hourly_sales_sink (
    hour         STRING,
    dt           STRING,
    hr           INT,
    total_sales  DECIMAL(14,2),
    total_orders BIGINT,
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3),
    PRIMARY KEY (hour) NOT ENFORCED
) WITH (
    'connector' = 'clickhouse',
    'url' = 'clickhouse://clickhouse:8123',
    'database' = 'dw_realtime',
    'table' = 'dws_hourly_sales',
    'username' = 'admin',
    'password' = 'admin123',
    'sink.batch-size' = '1000',
    'sink.flush-interval' = '5000'
);

INSERT INTO dws_hourly_sales_sink
SELECT
    CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00') AS hour,
    dt,
    hr,
    CAST(SUM(amount) AS DECIMAL(14,2)) AS total_sales,
    COUNT(DISTINCT order_id) AS total_orders,
    TUMBLE_START(event_time, INTERVAL '1' HOUR) AS window_start,
    TUMBLE_END(event_time, INTERVAL '1' HOUR) AS window_end
FROM order_source
WHERE status != 4
GROUP BY TUMBLE(event_time, INTERVAL '1' HOUR), dt, hr;

-- 1.3 每小时TOP10商品 (使用窗口TOP-N)
CREATE TABLE dws_top_products_sink (
    hour         STRING,
    dt           STRING,
    hr           INT,
    product_id   INT,
    product_name STRING,
    sales        DECIMAL(14,2),
    rank         BIGINT,
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3),
    PRIMARY KEY (hour, product_id) NOT ENFORCED
) WITH (
    'connector' = 'clickhouse',
    'url' = 'clickhouse://clickhouse:8123',
    'database' = 'dw_realtime',
    'table' = 'dws_hourly_top_products',
    'username' = 'admin',
    'password' = 'admin123'
);

INSERT INTO dws_top_products_sink
SELECT * FROM (
    SELECT
        CONCAT(dt, ' ', LPAD(CAST(hr AS STRING), 2, '0'), ':00') AS hour,
        dt, hr, product_id, product_name,
        CAST(SUM(amount) AS DECIMAL(14,2)) AS sales,
        ROW_NUMBER() OVER (
            PARTITION BY TUMBLE(event_time, INTERVAL '1' HOUR), dt, hr
            ORDER BY SUM(amount) DESC
        ) AS rank,
        TUMBLE_START(event_time, INTERVAL '1' HOUR) AS window_start,
        TUMBLE_END(event_time, INTERVAL '1' HOUR) AS window_end
    FROM order_source
    WHERE status != 4
    GROUP BY TUMBLE(event_time, INTERVAL '1' HOUR), dt, hr, product_id, product_name
) WHERE rank <= 10;
```

### Step 5: 历史数据回放 (Kafka Producer)

```python
# 读取 Hive DWD 数据，按时间顺序写入 Kafka，模拟实时流
# 容器内执行: python3 replay_orders.py
```

## 四、对比总结

| 维度 | Streamlit 方案 | 企业方案 |
|------|:---:|:---:|
| 数据处理 | 离线批处理 | 实时流计算 |
| 查询延迟 | 100-500ms (MySQL) | 5-50ms (ClickHouse) |
| 数据新鲜度 | T+0 (手动刷新) | 秒级 (Flink持续计算) |
| 可扩展性 | 单机 | 水平扩展 |
| 运维复杂度 | ⭐ 低 | ⭐⭐⭐ 高 |
| 适用场景 | 实训演示、快速原型 | 生产环境、大数据量 |
