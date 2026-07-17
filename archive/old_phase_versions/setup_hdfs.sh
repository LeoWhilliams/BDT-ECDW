#!/bin/bash
# 阶段0：创建 HDFS 目录并上传原始数据
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH

echo '========================================'
echo '阶段0：HDFS 环境初始化'
echo '========================================'

echo ''
echo '--- 1. 创建 HDFS 目录 ---'
hdfs dfs -mkdir -p /data/realtime_dw/source/order_data_2023
hdfs dfs -mkdir -p /data/realtime_dw/source/order_data_2024
hdfs dfs -mkdir -p /data/realtime_dw/ods/ods_order
echo 'OK: 目录已创建'

echo ''
echo '--- 2. 上传 product_dimension.csv ---'
hdfs dfs -put -f /root/BDT-ECDW/realtime_dw/data/product_dimension.csv /data/realtime_dw/source/
echo 'OK: 商品维度表已上传'

echo ''
echo '--- 3. 上传 2023年订单数据 (12个文件) ---'
for f in /root/BDT-ECDW/realtime_dw/data/order_data_2023/*.csv; do
    hdfs dfs -put -f "$f" /data/realtime_dw/source/order_data_2023/
    echo "  $(basename $f)"
done
echo 'OK: 2023年数据已上传'

echo ''
echo '--- 4. 上传 2024年订单数据 (12个文件) ---'
for f in /root/BDT-ECDW/realtime_dw/data/order_data_2024/*.csv; do
    hdfs dfs -put -f "$f" /data/realtime_dw/source/order_data_2024/
    echo "  $(basename $f)"
done
echo 'OK: 2024年数据已上传'

echo ''
echo '--- 5. 验证 ---'
echo '商品文件:'
hdfs dfs -ls /data/realtime_dw/source/product_dimension.csv

echo ''
echo '2023年订单文件数:'
hdfs dfs -ls /data/realtime_dw/source/order_data_2023/ | grep -c '.csv'

echo ''
echo '2024年订单文件数:'
hdfs dfs -ls /data/realtime_dw/source/order_data_2024/ | grep -c '.csv'

echo ''
echo '========================================'
echo 'HDFS 初始化完成！'
echo '========================================'
