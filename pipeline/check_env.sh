#!/bin/bash
# ============================================================
# 脚本名称 : check_env.sh
# 用途     : 检查容器环境是否满足数仓建模要求
# 执行环境 : tier4_stu 容器（Hive/HDFS）
# 作者     : 数据仓库建模项目
# 日期     : 2026-07-17
# ============================================================

echo "============================================"
echo "  电商数据仓库 - 环境检查"
echo "  时间: $(date '+%Y-%m-%d %H:%M:%S')"
echo "============================================"

PASS_COUNT=0
FAIL_COUNT=0

check_pass() { echo "  [PASS] $1"; PASS_COUNT=$((PASS_COUNT+1)); }
check_fail() { echo "  [FAIL] $1 - $2"; FAIL_COUNT=$((FAIL_COUNT+1)); }

# 1. 检查 Hive
echo ""
echo "--- 1. Hive 环境 ---"
if command -v hive &> /dev/null; then
    HIVE_VER=$(hive --version 2>&1 | head -1)
    check_pass "Hive 已安装: $HIVE_VER"
else
    check_fail "Hive 未找到" "请检查 Hive 安装"
fi

# 2. 检查 HDFS
echo ""
echo "--- 2. HDFS 环境 ---"
if command -v hdfs &> /dev/null; then
    HDFS_VER=$(hdfs version 2>&1 | head -1)
    check_pass "HDFS 客户端已安装: $HDFS_VER"
else
    check_fail "HDFS 客户端未找到" "请检查 Hadoop 安装"
fi

# 3. 检查 HDFS 连接
echo ""
echo "--- 3. HDFS 连接 ---"
if hdfs dfs -ls / &> /dev/null; then
    check_pass "HDFS 连接正常"
else
    check_fail "HDFS 连接失败" "请检查 HDFS 服务和网络"
fi

# 4. 检查 HiveServer2
echo ""
echo "--- 4. HiveServer2 ---"
if beeline -u "jdbc:hive2://localhost:10000" -n hive -e "SELECT 1" 2>&1 | grep -q "1"; then
    check_pass "HiveServer2 连接正常"
else
    check_fail "HiveServer2 不可用" "请启动 HiveServer2: hiveserver2 &"
fi

# 5. 检查 Hive 数据库
echo ""
echo "--- 5. Hive 数据库 ---"
if hive -e "SHOW DATABASES;" 2>&1 | grep -q "ecdw"; then
    check_pass "ecdw 数据库已存在"
else
    echo "  [INFO] ecdw 数据库不存在（将在建表阶段创建）"
    PASS_COUNT=$((PASS_COUNT+1))
fi

# 6. 检查 Python 依赖
echo ""
echo "--- 6. Python 环境 ---"
if command -v python3 &> /dev/null; then
    PY_VER=$(python3 --version)
    check_pass "Python3 已安装: $PY_VER"
else
    check_fail "Python3 未安装" "请安装 Python 3.8+"
fi

# 7. 检查数据文件
echo ""
echo "--- 7. 原始数据文件 ---"
DATA_DIR="/data/realtime_dw/source"
FILE_COUNT=$(hdfs dfs -ls -R "$DATA_DIR" 2>/dev/null | grep -c "\.csv$")
if [ "$FILE_COUNT" -gt 0 ]; then
    check_pass "HDFS 数据文件: ${FILE_COUNT} 个 CSV"
else
    echo "  [WARN] HDFS 数据文件未找到，请先执行 upload_data.py"
fi

echo ""
echo "============================================"
echo "  检查结果: 通过 ${PASS_COUNT} / 失败 ${FAIL_COUNT}"
echo "============================================"

if [ "$FAIL_COUNT" -gt 0 ]; then
    echo "请修复上述失败项后重新运行此脚本"
    exit 1
else
    echo "环境检查全部通过，可以开始数仓构建！"
    exit 0
fi
