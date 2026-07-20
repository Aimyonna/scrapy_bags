import scrapy
import json
from datetime import datetime
from urllib.parse import quote
from bags.items import BagsItem


class BagsSpider(scrapy.Spider):
    name = "bags"

    start_urls = ["https://www.bl.com/"]

    def parse(self, response):
        """Cookie 就绪后，对每个关键词发起 AJAX POST 请求"""
        self.logger.info("✅ Cookie 就绪，开始 AJAX 采集")

        with open("seed_keywords.json", "r", encoding="utf-8") as f:
            seeds = json.load(f)

        for seed in seeds:
            keyword = seed["keyword"]
            max_page = seed.get("max_page", 200)
            encoded = quote(keyword)

            yield scrapy.FormRequest(
                url="https://search.bl.com/js/mainGoodList.html",
                method="POST",
                formdata={
                    "k": keyword,
                    "pageIndex": "1",
                    "pageSize": "50",
                },
                headers={
                    "X-Requested-With": "XMLHttpRequest",
                    "channelId": "3",
                    "chnflg": "pc",
                    "Referer": f"https://search.bl.com/k-{encoded}.html",
                },
                callback=self.parse_ajax,
                meta={
                    "keyword": keyword,
                    "page": 1,
                    "max_page": max_page,
                },
            )

    def parse_ajax(self, response):
        """解析 mainGoodList.html 返回的 HTML 片段，提取商品并翻页"""
        keyword = response.meta["keyword"]
        page = response.meta["page"]
        max_page = response.meta["max_page"]

        # ---------- 统一 XPath 提取 ----------
        items = []
        for li in response.xpath('//li[@data-sku]'):
            # --- product_id ---
            sku = li.xpath('@data-sku').get()
            if not sku:
                continue

            # --- 先尝试从 <span data-sku goodsPrice goodsUrl goodsName> 提取 ---
            spans = li.xpath('.//span[@data-sku and @goodsPrice and @goodsName]')
            if spans:
                # 多 SKU 模式（书包/T恤）：每个 span 是一个独立商品
                for span in spans:
                    span_sku = span.xpath('@data-sku').get()
                    span_name = span.xpath('@goodsName').get()
                    span_price = span.xpath('@goodsPrice').get()
                    span_url = span.xpath('@goodsUrl').get()
                    if span_sku and span_name:
                        items.append({
                            "product_id": span_sku,
                            "name": span_name.strip(),
                            "price": (span_price or "").strip(),
                            "url": (span_url or "").strip(),
                        })
            else:
                # 单 SKU 模式（耳机/电风扇/牛奶）：直接从 li 提取
                name = (
                    li.xpath('.//div[contains(@class,"pro-name")]//a/@title').get()
                    or li.xpath('.//div[contains(@class,"pro-name")]//a/text()').get()
                )
                price = li.xpath('.//div[contains(@class,"money-fl")]/text()').get()
                url = li.xpath('.//div[contains(@class,"pro-img")]//a/@href').get()
                if sku and name:
                    items.append({
                        "product_id": sku,
                        "name": name.strip(),
                        "price": (price or "").strip().lstrip("￥"),
                        "url": (url or "").strip(),
                    })

        # ---------- 提取分类 & 店铺类型 ----------
        # categoryBackId 和 subYunType 在 li 级别，需要按顺序匹配
        li_elements = response.xpath('//li[@data-sku]')
        cat_map = {}  # sku -> category_id (might be shared across variants)
        shop_map = {}  # sku -> shop_type

        _cat_fallback = ""
        for li in li_elements:
            sku = li.xpath('@data-sku').get()
            cat_id = li.xpath('.//input[@name="categoryBackId"]/@value').get()
            sub_yun = li.xpath('.//input[@class="subYunType"]/@value').get()
            shop_text = li.xpath(
                './/div[contains(@class,"pro-assess-right")]/text()'
            ).get()

            if cat_id:
                _cat_fallback = cat_id
            # categoryBackId 通常在一个 li 的所有 span 变体中共享
            _effective_cat = cat_id or _cat_fallback

            # 判断店铺类型
            if sub_yun == "1" or (shop_text and "自营" in shop_text):
                _shop = "自营"
            else:
                _shop = "第三方"

            # 关联到该 li 下所有 span 变体
            spans_in_li = li.xpath('.//span[@data-sku and @goodsPrice and @goodsName]')
            if spans_in_li:
                for span in spans_in_li:
                    span_sku = span.xpath('@data-sku').get()
                    if span_sku:
                        cat_map[span_sku] = _effective_cat
                        shop_map[span_sku] = _shop
            else:
                cat_map[sku] = _effective_cat
                shop_map[sku] = _shop

        # ---------- 生成 Item ----------
        crawl_time = datetime.now().isoformat()
        for it in items:
            pid = it["product_id"]

            # price 转 float（Hive DOUBLE 列需要数字类型）
            try:
                _price = float(it["price"].replace(",", ""))
            except (ValueError, AttributeError):
                _price = 0.0

            item = BagsItem()
            item["product_id"] = pid
            item["name"] = it["name"]
            item["price"] = _price
            item["url"] = it["url"]
            item["category_id"] = cat_map.get(pid, "")
            item["shop_type"] = shop_map.get(pid, "第三方")
            item["crawl_time"] = crawl_time
            item["source"] = "bl.com"
            yield item

        self.logger.info(
            f"🔍 [{keyword}] 第 {page} 页 → {len(items)} 个商品"
        )

        # ---------- 翻页 ----------
        if len(items) >= 50 and page < max_page:
            next_page = page + 1
            encoded = quote(keyword)
            yield scrapy.FormRequest(
                url="https://search.bl.com/js/mainGoodList.html",
                method="POST",
                formdata={
                    "k": keyword,
                    "pageIndex": str(next_page),
                    "pageSize": "50",
                },
                headers={
                    "X-Requested-With": "XMLHttpRequest",
                    "channelId": "3",
                    "chnflg": "pc",
                    "Referer": f"https://search.bl.com/k-{encoded}.html",
                },
                callback=self.parse_ajax,
                meta={
                    "keyword": keyword,
                    "page": next_page,
                    "max_page": max_page,
                },
            )
        elif len(items) >= 50:
            self.logger.info(
                f"📄 [{keyword}] 已达 max_page={max_page}，停止翻页"
            )
        else:
            self.logger.info(
                f"🏁 [{keyword}] 已到末页（本页 {len(items)} < 50）"
            )
