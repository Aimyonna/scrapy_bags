#!/usr/bin/env python3
"""
清空旧数据 → 重建 Kafka Topic → 推入干净数据 → 上传 HDFS → Hive 刷新分区

配置来源: config.py（可复制 config.example.py 修改）
"""
import json
import os
import subprocess
import time

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_HOME,
    HDFS_NAMENODE,
)

TODAY = time.strftime("%Y-%m-%d")
INPUT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), f"bags_output_{TODAY}.jsonl")
HDFS_DIR = f"/data/bags/dt={TODAY}"
HDFS_PATH = f"{HDFS_DIR}/bags_output.jsonl"


def run(cmd, desc=""):
    print(f"\n>>> {desc}")
    result = subprocess.run(
        cmd, shell=True, executable="/bin/bash",
        capture_output=True, text=True
    )
    if result.returncode != 0 and "already marked for deletion" not in result.stderr:
        print(f"STDERR: {result.stderr}")
    print(f"STDOUT: {result.stdout.strip()}")
    return result.returncode == 0


# ---- 1. 删除旧 Topic ----
run(
    f"{KAFKA_HOME}/bin/kafka-topics.sh --delete "
    f"--bootstrap-server {KAFKA_BOOTSTRAP_SERVERS} --topic {KAFKA_TOPIC}",
    "1/5 删除旧 topic"
)
time.sleep(3)

# ---- 2. 重建 Topic ----
run(
    f"{KAFKA_HOME}/bin/kafka-topics.sh --create "
    f"--bootstrap-server {KAFKA_BOOTSTRAP_SERVERS} --topic {KAFKA_TOPIC} "
    f"--partitions 6 --replication-factor 2",
    "2/5 重建干净 topic"
)
time.sleep(2)

# ---- 3. 推数据到 Kafka ----
print(f"\n>>> 3/5 推送数据到 Kafka ...")
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "acks": "1"})
count = 0
with open(INPUT_FILE, "r", encoding="utf-8") as f:
    for line in f:
        producer.produce(KAFKA_TOPIC, value=line.strip().encode("utf-8"))
        producer.poll(0)
        count += 1
        if count % 500 == 0:
            print(f"   已推送 {count} 条...")
producer.flush()
print(f"   ✅ Kafka 写入完成: {count} 条")

# ---- 4. 上传 HDFS ----
run(
    f"hdfs dfs -mkdir -p {HDFS_DIR} && "
    f"hdfs dfs -put -f {INPUT_FILE} {HDFS_PATH}",
    "4/5 上传 HDFS"
)

# ---- 5. Hive 刷新分区 ----
run(
    f"hive -e \"USE bags_db; MSCK REPAIR TABLE bags_products_daily;\"",
    "5/5 Hive 刷新分区"
)

# ---- 验证 ----
print(f"\n{'='*50}")
print(f"✅ 全部完成！")
print(f"   Kafka topic: {KAFKA_TOPIC} ({count} 条)")
print(f"   HDFS:        {HDFS_NAMENODE}{HDFS_PATH}")
print(f"   日期:        {TODAY}")
print(f"{'='*50}")
