#!/bin/bash
# ============================================================
# 企业级实时大屏 — 一键部署脚本
# 执行: bash deploy.sh
# ============================================================
set -e

NETWORK="tier4_hadoop_net"
CH_PASSWORD="admin123"

echo "========================================"
echo " 企业级实时数据大屏 — 部署"
echo "========================================"

# ---- Step 1: 部署 ClickHouse ----
echo ""
echo "[1/5] 部署 ClickHouse..."
if docker ps --format '{{.Names}}' | grep -q '^clickhouse$'; then
    echo "  ClickHouse 已在运行"
else
    docker run -d --name clickhouse \
        --network $NETWORK \
        -p 8123:8123 -p 9000:9000 -p 9004:9004 \
        -e CLICKHOUSE_DB=dw_realtime \
        -e CLICKHOUSE_USER=admin \
        -e CLICKHOUSE_PASSWORD=$CH_PASSWORD \
        clickhouse/clickhouse-server:latest 2>/dev/null || \
    docker run -d --name clickhouse \
        --network $NETWORK \
        -p 8123:8123 -p 9000:9000 -p 9004:9004 \
        clickhouse/clickhouse-server:latest
    echo "  ClickHouse 已启动 (admin / ${CH_PASSWORD})"
fi

# ---- Step 2: 初始化 ClickHouse 表结构 ----
echo ""
echo "[2/5] 初始化 ClickHouse 表..."
sleep 5  # 等待 ClickHouse 就绪
docker cp clickhouse/init.sql clickhouse:/tmp/ 2>/dev/null || true
docker exec clickhouse clickhouse-client --user admin --password $CH_PASSWORD \
    --multiquery < enterprise-viz/clickhouse/init.sql 2>/dev/null || \
docker exec clickhouse clickhouse-client --multiquery < enterprise-viz/clickhouse/init.sql
echo "  ClickHouse 表已创建"

# ---- Step 3: 创建 Kafka Topics ----
echo ""
echo "[3/5] 创建 Kafka Topics..."
docker exec tier5_stu_kf_kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic order_stream --partitions 3 --replication-factor 1 \
    2>/dev/null && echo "  order_stream 已创建" || echo "  order_stream 已存在"

docker exec tier5_stu_kf_kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic dws_hourly_agg --partitions 1 --replication-factor 1 \
    2>/dev/null && echo "  dws_hourly_agg 已创建" || echo "  dws_hourly_agg 已存在"

# ---- Step 4: 导出 DWD 数据用于回放 ----
echo ""
echo "[4/5] 从 Hive DWD 导出数据..."
docker exec tier4_stu_client bash -c "
export LC_ALL=C
export PATH=/opt/hive/bin:/opt/hadoop/bin:\$PATH
hive -S -e \"
USE ecdw;
SELECT CONCAT_WS('\t',
    order_id, user_id, product_id, product_name,
    amount, create_time, status, dt, CAST(hr AS STRING))
FROM dwd_order ORDER BY create_time;
\" 2>/dev/null | grep -v -E 'SLF4J|JAVA_TOOL|Picked up|Logging init|^$' > /tmp/dwd_orders.tsv
echo \"  导出: \$(wc -l < /tmp/dwd_orders.tsv | tr -d ' ') 条\"
"

# ---- Step 5: 启动数据回放 ----
echo ""
echo "[5/5] 启动历史数据回放到 Kafka..."
docker cp enterprise-viz/kafka/replay_orders.py tier4_stu_client:/tmp/ 2>/dev/null || true
docker exec tier4_stu_client bash -c "
pip install confluent-kafka 2>/dev/null
python3 /tmp/replay_orders.py --csv /tmp/dwd_orders.tsv --speed 1000 --broker tier5_stu_kf_kafka:9092
" &

REPLAY_PID=$!

echo ""
echo "========================================"
echo " 部署完成！"
echo "========================================"
echo ""
echo " 组件状态:"
echo "   Kafka     : tier5_stu_kf_kafka:9092"
echo "   Flink     : http://localhost:8081"
echo "   ClickHouse: http://localhost:8123"
echo ""
echo " 下一步:"
echo "   1. 打开 Flink Web UI: http://localhost:8081"
echo "   2. 提交 Flink SQL Job: submit-job.sh"
echo "   3. 部署 Grafana: docker run -d --name grafana \\"
echo "        --network $NETWORK -p 3000:3000 grafana/grafana"
echo "   4. Grafana 中添加 ClickHouse 数据源"
echo "   5. 导入大屏 Dashboard JSON"
echo "   6. 打开 http://localhost:3000 查看实时大屏"
echo ""
echo " 数据回放 PID: $REPLAY_PID"
echo " 查看进度: tail -f (数据回放会持续10-15分钟完成全部104万条)"
