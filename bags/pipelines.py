import json
import logging
import os
from datetime import datetime

from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

logger = logging.getLogger(__name__)


class KafkaPipeline:
    """将 Item 推入 Kafka Topic — 惰性连接，不阻塞 Spider 启动"""

    def __init__(self):
        self.producer = None
        self.kafka_ok = False
        self._init_attempted = False

    def _lazy_init(self, spider):
        """首次使用 Item 时才尝试连接 Kafka，避免启动时阻塞"""
        if self._init_attempted:
            return
        self._init_attempted = True
        try:
            from confluent_kafka import Producer

            self.producer = Producer(
                {
                    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                    "acks": "1",
                    "compression.type": "gzip",
                    "message.send.max.retries": 1,
                    "socket.timeout.ms": 3000,
                }
            )
            self.kafka_ok = True
            spider.logger.info(
                f"✅ Kafka 已连接 ({KAFKA_BOOTSTRAP_SERVERS})"
            )
        except Exception as e:
            self.kafka_ok = False
            spider.logger.warning(f"⚠️ Kafka 不可用 ({e})，仅写本地备份")

    def open_spider(self, spider):
        pass  # 不阻塞，连接推迟到第一条数据到达时

    def close_spider(self, spider):
        if self.kafka_ok and self.producer:
            self.producer.flush()
            spider.logger.info("✅ Kafka Producer 已关闭")

    def process_item(self, item, spider):
        self._lazy_init(spider)
        if self.kafka_ok:
            try:
                payload = json.dumps(dict(item), ensure_ascii=False).encode("utf-8")
                self.producer.produce(KAFKA_TOPIC, value=payload)
                self.producer.poll(0)  # 触发 delivery callback，非阻塞
            except Exception as e:
                spider.logger.warning(f"Kafka 发送失败: {e}")
        return item


class JsonBackupPipeline:
    """本地 JSON 兜底 — 每行一条 JSON（NDJSON 格式），Kafka 挂了也有备份。按日期命名避免跨天覆盖"""

    def open_spider(self, spider):
        today = datetime.now().strftime("%Y-%m-%d")
        filename = f"bags_output_{today}.jsonl"
        self.filepath = os.path.join(os.getcwd(), filename)
        self.file = open(self.filepath, "a", encoding="utf-8")
        self.count = 0
        spider.logger.info(f"📄 JSON 备份文件已打开: {self.filepath}")

    def close_spider(self, spider):
        self.file.close()
        spider.logger.info(f"📄 JSON 备份文件已关闭 ({self.count} 条)")

    def process_item(self, item, spider):
        line = json.dumps(dict(item), ensure_ascii=False)
        self.file.write(line + "\n")
        self.file.flush()
        self.count += 1
        return item
