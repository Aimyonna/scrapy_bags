# Scrapy Bags — 百联电商数据采集系统

  基于 Scrapy 的百联集团电商平台（`search.bl.co
  m`）商品数据采集系统，通过 Kafka
  实时推入大数据集群进行流/批处理与分析。

  ## 架构

  www.bl.com (Cookie)
      │
      ▼
  POST /js/mainGoodList.html  ← AJAX API,
  pageSize=50
      │
      ▼
  Scrapy Spider (统一 XPath 解析)
      │
      ├──→ KafkaPipeline ──→ Kafka (bags_raw)
      └──→ JsonBackupPipeline ──→
  bags_output.jsonl (本地 NDJSON)

  ## 快速开始

  ```bash
  python -m venv venv
  source venv/bin/activate      # Windows:
  venv\Scripts\activate
  pip install -r requirements.txt

  # 复制配置文件，填入你的集群地址
  cp config.example.py config.py

  # 修改种子文件后运行
  scrapy crawl bags

  数据字段

  ┌─────────────┬────────────────┐
  │    字段     │      说明      │
  ├─────────────┼────────────────┤
  │ product_id  │ 商品唯一标识   │
  ├─────────────┼────────────────┤
  │ name        │ 商品名称       │
  ├─────────────┼────────────────┤
  │ price       │ 当前售价       │
  ├─────────────┼────────────────┤
  │ url         │ 商品详情页链接 │
  ├─────────────┼────────────────┤
  │ category_id │ 平台分类 ID    │
  ├─────────────┼────────────────┤
  │ shop_type   │ 自营 / 第三方  │
  ├─────────────┼────────────────┤
  │ crawl_time  │ 采集时间戳     │
  ├─────────────┼────────────────┤
  │ source      │ 固定 bl.com    │
  └─────────────┴────────────────┘

  关键技术

  - CloudWAF 绕过: Cookie 预热 + Referer
  注入，破华为云 WAF 拦截
  - AJAX 全量采集: 直接调用 mainGoodList.html
  接口，每页稳定 50 条（比静态页多 30%~400%）
  - confluent-kafka: librdkafka
  原生客户端，兼容 Kafka 3.6+
  - 惰性连接 + 优雅降级: Kafka
  不可用时自动降级为本地 JSONL，不丢数据

  配置

  复制 config.example.py →
  config.py，修改集群地址：

  KAFKA_BOOTSTRAP_SERVERS = "your-broker:9092"
  KAFKA_TOPIC = "bags_raw"
  HDFS_NAMENODE = "hdfs://your-namenode:9820"

  采集结果示例

  {
    "product_id": "10177140",
    "name": "新希望 4.0纯牛奶200ml*10盒*2箱",
    "price": "49.90",
    "url":
  "https://product.bl.com/10177140.html",
    "category_id": "102874",
    "shop_type": "第三方",
    "crawl_time": "2026-07-17T02:28:01",
    "source": "bl.com"
  }

  License

  MIT
  ```