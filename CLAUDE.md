# 电商数据仓库项目 - Claude 工作指引

## 项目概述
- **目标**：构建 Hive 分层数仓（ODS→DWD→DWS），同步 DWS 汇总数据到 MySQL
- **技术栈**：Hive 2.3.2, HDFS 2.7.4, MySQL 8.0, Python 3.8+
- **数据规模**：~110万条订单（2023-2024），200个商品维度

## 关键文档
| 文档 | 路径 | 用途 |
|------|------|------|
| 需求文档 | `docs/01-需求文档.md` | 完整需求规格说明 |
| 执行指南 | `docs/02-执行指南.md` | 分步操作手册 |
| 数据分析方案 | `docs/03-数据分析方案.md` | 业务分析SQL |
| 数据大屏方案 | `docs/04-数据大屏方案.md` | 大屏布局与技术栈 |
| 容器操作指南 | `docs/05-容器操作指南.md` | Docker 环境操作 |
| 开发提示词 | `docs/06-开发提示词.md` | 原始开发指引 |
| Hive关联MySQL | `docs/07-Hive关联MySQL操作文档.md` | JDBC 外部表参考 |
| 数仓讲义 | `docs/file/D9-数据仓库概念解析.md` | 理论知识参考 |

## 开发原则
- 本地编写脚本，手动上传至容器（tier4_stu/tier5_stu_kf）执行
- 每完成一个阶段记录日志到 `dev_logs/`
- 所有 HQL 脚本包含头部注释（用途、作者、日期）
- 分区字段：dt STRING（yyyy-MM-dd），hr INT（0-23）
- 存储格式：ODS=TEXTFILE，DWD/DWS=PARQUET

## 架构分层
```
CSV源文件 → HDFS → ODS(Hive外部表/TEXTFILE) → DWD(Hive内部表/PARQUET) → DWS(Hive/PARQUET) → MySQL
```

## 关键约定
- 维度关联：使用 Hive 内部表 `dim_product`（非 JDBC 外部表），性能更优
- 数据清洗：过滤 `status=4`（主动取消）的订单
- 分区策略：所有事实表按 dt + hr 二级分区
- 幂等性：加载脚本支持重复执行，使用 INSERT OVERWRITE

## 脚本目录
```
scripts/
├── ods/        # ODS 建表 + 数据加载
├── dwd/        # DWD 建表 + 维度表 + ETL
├── dws/        # DWS 建表 + 聚合
├── sync/       # Hive→MySQL 同步
└── utils/      # 工具脚本（上传等）
```
