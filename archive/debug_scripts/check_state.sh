#!/bin/bash
export LC_ALL=C
export PATH=/opt/hive/bin:/opt/hadoop/bin:$PATH
echo '--- Checking Hive state ---'
hive -S -e "USE ecdw; SHOW TABLES;" 2>&1
echo ''
echo '--- Count ods_order ---'
hive -S -e "USE ecdw; SELECT COUNT(*) FROM ods_order;" 2>&1
echo ''
echo '--- Count ods_staging ---'
hive -S -e "USE ecdw; SELECT COUNT(*) FROM ods_staging;" 2>&1
echo DONE
