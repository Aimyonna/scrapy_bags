# CLAUDE.md — Scrapy Bags 项目架构

百联电商平台商品数据采集系统。基于 Scrapy + AJAX API，通过 Kafka 推入大数据集群做实时分析。

---

## 项目结构

```
bags/                       # Scrapy 模块
├── spiders/bagspider.py    # 主爬虫（AJAX POST → mainGoodList.html）
├── items.py                # 8 字段 Item 定义
├── pipelines.py            # KafkaPipeline (confluent-kafka) + JsonBackupPipeline
├── settings.py             # 并发/限速/Pipeline 配置
└── middlewares.py          # CloudWafMiddleware（破 418 拦截）
seed_keywords.json          # 关键词种子文件
requirements.txt            # Python 依赖
scrapy.cfg                  # Scrapy 项目配置
```

---

## 核心架构

```
www.bl.com (取Cookie)
    ↓
POST /js/mainGoodList.html  ← AJAX 接口，pageSize=50
    ↓
解析 HTML 片段 (<li data-sku>)
    ↓
KafkaPipeline ──→ Kafka bags_raw topic
JsonBackupPipeline ──→ bags_output.jsonl（本地 NDJSON）
```

---

## 关键设计决策

1. **AJAX 接口代替静态页**: 静态搜索页每页仅 10~38 条，`mainGoodList.html` 每页稳定 50 条
2. **confluent-kafka 代替 kafka-python**: kafka-python 不支持 Kafka 3.6+ 协议
3. **统一 XPath 解析**: 不再区分 Format A/B，优先找 `<span data-sku goodsPrice goodsUrl goodsName>`，回退到 li 级直接提取
4. **翻页自动停止**: 返回商品数 < 50 时判定末页
5. **惰性 Kafka 连接**: 第一条数据到达时连接，集群不可用则降级本地备份

---

## 运行

```bash
source venv/bin/activate
pip install -r requirements.txt
scrapy crawl bags
```

---

## 环境变量（可选，.env 文件）

| 变量 | 默认值 | 说明 |
|:---|:---|:---|
| `KAFKA_BOOTSTRAP_SERVERS` | `broker1:9092,broker2:9092,broker3:9092` | Kafka 集群地址 |
| `KAFKA_TOPIC` | `bags_raw` | 目标 Topic |

---

## 注意事项

- 必须从 `www.bl.com` 获取 Cookie 后才能访问搜索接口
- CloudWafMiddleware 自动注入 Referer 绕过拦截
- `pageSize=50` 硬编码在 spider 中，调大会触发反爬
- Kafka 不可用时数据仅写本地 JSONL，不丢数据
