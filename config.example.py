"""
集群配置模板 — 可安全提交到 Git
复制为 config.py 并填入你的集群地址
"""
import os

# Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker1:9092,broker2:9092,broker3:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "bags_raw")
KAFKA_HOME = os.getenv("KAFKA_HOME", "/opt/module/kafka")

# HDFS
HDFS_NAMENODE = os.getenv("HDFS_NAMENODE", "hdfs://namenode:9820")

# Scrapy
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
CONCURRENT_REQUESTS = int(os.getenv("CONCURRENT_REQUESTS", "4"))
DOWNLOAD_DELAY = float(os.getenv("DOWNLOAD_DELAY", "0.5"))
