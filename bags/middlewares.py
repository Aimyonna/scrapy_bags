from scrapy import signals
from itemadapter import ItemAdapter


class BagsSpiderMiddleware:

    @classmethod
    def from_crawler(cls, crawler):
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def process_spider_input(self, response, spider):
        return None

    def process_spider_output(self, response, result, spider):
        for i in result:
            yield i

    def process_spider_exception(self, response, exception, spider):
        pass

    async def process_start(self, start):
        async for item_or_request in start:
            yield item_or_request

    def spider_opened(self, spider):
        spider.logger.info("Spider opened: %s" % spider.name)


class BagsDownloaderMiddleware:

    @classmethod
    def from_crawler(cls, crawler):
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def process_request(self, request, spider):
        return None

    def process_response(self, request, response, spider):
        return response

    def process_exception(self, request, exception, spider):
        pass

    def spider_opened(self, spider):
        spider.logger.info("Spider opened: %s" % spider.name)


class CloudWafMiddleware:
    """
    破 CloudWAF 418 拦截：
    - 请求 search.bl.com 前自动带 Referer: www.bl.com
    - 自动追加浏览器级请求头
    """

    def process_request(self, request, spider):
        if "search.bl.com" in request.url:
            if "Referer" not in request.headers:
                request.headers["Referer"] = b"https://www.bl.com/"
            request.headers.setdefault("Accept", b"text/html,application/xhtml+xml")
            request.headers.setdefault("Accept-Language", b"zh-CN,zh;q=0.9")
        return None
