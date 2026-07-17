# BDT 电商数据仓库建模项目

> **完整方案**：离线数仓（Hive ODS→DWD→DWS→MySQL）+ 实时管道（模拟器→Kafka→ClickHouse）+ 可视化大屏（Streamlit 一键启停）

---

## 项目架构

```
┌────────────────── 离线数仓 ──────────────────┐    ┌──────── 实时管道 ─────────┐
                                                    │
CSV(110万) → Hive ODS → Hive DWD → Hive DWS        │  Python模拟器(5条/秒)
              PARQUET     PARQUET     PARQUET       │       ↓
                 │           │           │          │     Kafka
                 ▼           ▼           ▼          │       ↓
              HDFS        dim_product   MySQL       │  Python消费者
                                        ↓           │       ↓
                                    Streamlit ←─────│  ClickHouse
                                    大屏(历史)      │  大屏(实时,3s刷新)
└──────────────────────────────────────────────────┘
```

| 层  | 表名                         | 行数       | 存储       |
| --- | ---------------------------- | ---------- | ---------- |
| ODS | `ecdb.ods_order`           | 1,100,448  | Hive PARQUET  |
| DIM | `ecdb.dim_product`        | 200        | Hive TEXTFILE |
| DWD | `ecdb.dwd_order`          | 1,045,218  | Hive PARQUET  |
| DWS | `ecdb.dws_hourly_sales`       | 17,544     | Hive + MySQL  |
| DWS | `ecdb.dws_hourly_top_products` | 175,192    | Hive + MySQL  |
| RT  | `ecdb.realtime_orders`        | 实时流入   | ClickHouse    |

**全链路数据一致率：100%** — DWD 金额 = DWS 金额 = MySQL 金额 = ¥11,545,621,010.58

---

## 目录结构

```
BDT-ECDW/
├── README.md                          # 本文档
├── CLAUDE.md                          # AI 助手项目指引
│
├── docs/                              # 文档（7 份，编号命名）
│   ├── 01-需求文档.md
│   ├── 02-执行指南.md
│   ├── 03-数据分析方案.md
│   ├── 04-数据大屏方案.md
│   ├── 05-容器操作指南.md
│   ├── 06-开发提示词.md
│   └── 07-Hive关联MySQL操作文档.md
│
├── pipeline/                          # ⭐ 数仓构建脚本（阶段 0→5）
│   ├── check_env.sh                   # 0. 环境检查
│   ├── phase0_hdfs_upload.sh          # 0. HDFS 上传
│   ├── import_product_to_mysql.py     # 0. 商品维度 → MySQL
│   ├── setup_mysql_product.sql        # 0. MySQL 建表
│   ├── phase1_ods_ctas.sh             # 1. ODS 层 CTAS
│   ├── phase2_dwd_etl.sh              # 2. DWD 层 ETL
│   ├── phase3_dws_agg.sh              # 3. DWS 层聚合
│   ├── phase4a_export_hive.sh         # 4. Hive → TSV 导出
│   ├── phase4b_mysql_import.sql       # 4. MySQL 导入
│   └── phase5_validate.sh             # 5. 全链路验证
│
├── scripts/                           # HQL 参考脚本
│   ├── ods/   create_ods_order.hql
│   ├── dwd/   create_dim_product.hql, create_dwd_order.hql, etl_dwd.hql
│   ├── dws/   create_dws_tables.hql, agg_dws.hql
│   └── sync/  create_mysql_dws.sql
│
├── realtime/                          # 实时管道
│   ├── start_all.py                   #   一键启动（模拟器 + 消费者）
│   ├── order_simulator.py             #   Kafka Producer（可独立运行）
│   ├── kafka_to_clickhouse.py         #   Kafka Consumer（可独立运行）
│   └── requirements.txt
│
├── dashboard/                         # Streamlit 大屏
│   ├── app.py                         #   侧面栏一键启停 + 实时刷新
│   ├── config.py                      #   MySQL + ClickHouse 配置
│   └── requirements.txt
│
├── dev_logs/                          # 开发日志 + 项目复盘
├── realtime_dw/data/                  # 原始 CSV（24 个月订单 + 1 维表）
└── archive/                           # 归档（调试/失败版本）
```

---

## 数仓构建流程

### 环境

| 组件 | 容器 | 关键信息 |
|------|------|----------|
| Hive 2.3.2 | `tier4_stu_client` | `/opt/hive/bin/hive` |
| HDFS 2.7.4 | `tier4_stu_client` | `fs.defaultFS=file:///` |
| MySQL 8.0 | `tier5_stu_kf_mysql` | `localhost:3307` |
| Kafka 7.6.1 | `tier5_stu_kf_kafka` | `tier5_stu_kf_kafka:9092` |
| ClickHouse 26.x | `clickhouse` | `localhost:8124`, user: `default`, pass: `clickhouse` |

### 阶段 0 — 环境准备

```bash
bash pipeline/phase0_hdfs_upload.sh
python pipeline/import_product_to_mysql.py --csv realtime_dw/data/product_dimension.csv
```

结果：HDFS 25 个文件 | MySQL `product` 200 条

### 阶段 1 — ODS 层

```bash
bash pipeline/phase1_ods_ctas.sh
```

策略：LOAD DATA LOCAL INPATH → 暂存表 → CTAS PARQUET
注意：需求文档要求的 `MSCK REPAIR TABLE` 分区方案因容器 `fs.defaultFS=file:///` 无法实现，改用内部表非分区 CTAS，dt/hr 作为普通字段。

结果：`ods_order` 1,100,448 行

### 阶段 2 — DWD 层

```bash
bash pipeline/phase2_dwd_etl.sh
```

策略：建 `dim_product` → `INSERT INTO dwd_order SELECT ... LEFT JOIN dim_product WHERE status != 4`
注意：需求文档要求的 JDBC 外部表关联改为 Hive 内部维度表 `dim_product`，避免跨容器网络问题。

结果：`dwd_order` 1,045,218 行 | product_name 无 NULL | status=4 残留 0

### 阶段 3 — DWS 层

```bash
bash pipeline/phase3_dws_agg.sh
```

策略：`GROUP BY dt,hr` 汇总 + `ROW_NUMBER() OVER(PARTITION BY dt,hr ORDER BY SUM(amount) DESC) WHERE rank<=10`

结果：`dws_hourly_sales` 17,544 / `dws_hourly_top_products` 175,192

### 阶段 4 — Hive → MySQL 同步

```bash
bash pipeline/phase4a_export_hive.sh     # Hive → TSV
# docker cp 中转 TSV 到 MySQL 容器
mysql < pipeline/phase4b_mysql_import.sql # MySQL LOAD DATA INFILE
```

结果：MySQL 与 Hive 完全一致：17,544 + 175,192

### 阶段 5 — 验证

```bash
bash pipeline/phase5_validate.sh
```

| 检查项 | 结果 |
|--------|------|
| ODS→DWD 行数差值 | 0 |
| DWD→DWS 金额差值 | ¥0.00 |
| MySQL 与 Hive 一致性 | 完全一致 |
| 大促数据验证 | 618 峰值 ¥1.50 亿（13,584 单） |

---

## 实时管道

### 启动方式

**方式一：大屏侧边栏一键启停（推荐）**

```bash
cd dashboard && streamlit run app.py --server.port 8501
```

浏览器打开 `http://localhost:8501`，侧边栏点 **▶ 启动** 即可同时启动模拟器和消费者，**⏹ 停止** 即可关闭。

**方式二：独立终端**

```bash
# 终端 1：一键启停（Ctrl+C 同时停止）
python realtime/start_all.py

# 终端 2：大屏
cd dashboard && streamlit run app.py --server.port 8501
```

### 数据流

```
Python(5条/秒) → Kafka(realtime_orders) → ClickHouse(ecdw.realtime_orders)
                                                    ↓
                                            Streamlit 大屏 (3 秒刷新)
```

### ClickHouse 性能

| 查询 | Hive MR | MySQL | ClickHouse |
|------|---------|-------|------------|
| 品类聚合 (175K 行) | ~2.3s | ~0.2s | **0.008s** (287×) |

---

## 查看数据

### MySQL（Navicat / VSCode 插件）

```
Host: localhost  Port: 3307  User: root  Password: root  Database: test_db
```

### MySQL（命令行）

```powershell
docker exec tier5_stu_kf_mysql mysql -uroot -proot test_db -e "SELECT * FROM dws_hourly_sales LIMIT 10"
```

### Hive

```powershell
docker exec tier4_stu_client /opt/hive/bin/hive -e "USE ecdw; SELECT COUNT(*) FROM ods_order;"
```

### ClickHouse

```powershell
docker exec clickhouse clickhouse-client --user default --password clickhouse -q "SELECT COUNT(*) FROM ecdw.realtime_orders"
```

---

## 需求差异说明

| 需求文档 | 实际实现 | 原因 |
|----------|----------|------|
| ODS 按 dt/hr 分区 + MSCK REPAIR | CTAS 非分区 PARQUET | `fs.defaultFS=file:///` 无法读 HDFS 外部表 |
| JDBC 外部表关联 MySQL 维度 | Hive 内部表 `dim_product` | 避免跨容器 JDBC 连接稳定性问题 |
| 6.5 节 `product_dim` 外部表 | 未实现 | 同上，改为内部表方案 |

---

## 关键踩坑

| #  | 问题 | 根因 | 解决 |
|----|------|------|------|
| 1  | Hive 外部表读 HDFS 返回 0 行 | `fs.defaultFS=file:///` | 内部表 + LOAD DATA LOCAL |
| 2  | 动态分区 INSERT 卡死 95% | 1.7 万分区 × 1.1M 行 OOM | 改用 CTAS |
| 3  | Python 2 不支持 f-string | 容器 Python 2.7 | 全用纯 Hive SQL |
| 4  | PowerShell 多行 SQL 转义 | PS 与 bash 引号冲突 | 脚本文件化 |
| 5  | ClickHouse 26.x 强制认证 | 新版安全策略 | 环境变量设置 |
| 6  | Docker `<` 重定向不支持 | PS 不支持 | `bash -c` 包装 |

---

## 技术栈

| 角色 | 技术 |
|------|------|
| 数仓引擎 | Hive 2.3.2 + HDFS 2.7.4 |
| 关系存储 | MySQL 8.0 |
| 消息队列 | Kafka 7.6.1 |
| OLAP | ClickHouse 26.x |
| 可视化 | Streamlit + Plotly |
| 容器化 | Docker |
| 语言 | HQL / SQL / Python 3 / Bash / PowerShell |
