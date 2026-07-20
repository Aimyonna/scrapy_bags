百联电商商品数据全量采集与实时分发系统
时间：2026.03-07｜个人独立开发｜https://github.com/Aimyonna/scrapy_bags.git
背景：百联电商（search.bl.com）部署华为云CloudWAF+阿里云CDN，搜索页滚屏AJAX动态加载。Scrapy直连返418，静态页每类仅吐10~38条（浏览器实显50条），遗漏20%~80%。
职责：独立完成反爬逆向→API协议发现→Kafka客户端适配→Hive数据仓库建表→全链路自动化，交付采集→实时分发→冷备归档→SQL即查的完整数据管道。

核心技术难点及攻关
• AJAX真数据源发现：F12定位/js/mainGoodList.html POST接口，直接返回完整50条HTML片段，单页数据量较静态页提升30%~400%。分类ID和店铺类型从response的hidden input直接提取，不依赖页面JS变量。
• CloudWAF 418绕过：先访www.bl.com（无防护）获Cookie→所有AJAX请求注入X-Requested-With+Referer，模拟站内Ajax调用稳定绕过。
• kafka-python协议不兼容：Kafka 3.9.2集群拒绝kafka-python 3.0.8连接，替换为confluent-kafka（librdkafka原生客户端），惰性连接+优雅降级，集群不可用时自动落本地JSONL不丢数据。
• 双格式HTML统一XPath：多SKU品用<span data-sku goodsPrice goodsUrl goodsName>携带字段，单SKU品字段散落.pro-img/.money-fl/.pro-name。Spider优先span提取，不存在回退li级XPath，一套逻辑覆盖全品类。
• HDFS/Hive数据仓库：HDFS按dt=YYYY-MM-DD分区归档，Hive建外表挂JsonSerDe直读JSONL，MSCK REPAIR自动识别新分区，省去ETL导数据环节。价格字段JSON字符串与Hive DOUBLE不兼容，改spider输出float类型+存量数据回修解决。
• 全链路自动化：bags_cron.sh一键串联爬虫→Kafka推送→HDFS归档→Hive分区刷新，支持crontab每日凌晨定时执行。

项目成果
• 5品类4,834条商品结构化采集，8字段完整，较初版静态页方案提升14倍（341→4,834）。
• Kafka（6分区×2副本）+HDFS+Hive三层落库，多次请求全200，零丢消息，单次采集耗时69秒。
• 翻页自动判定末页（<50条即停），无需人工预设页码。
• Hive外表直查：自营/第三方均价对比（¥501 vs ¥145），跨品类价格分布一键SQL即可。
