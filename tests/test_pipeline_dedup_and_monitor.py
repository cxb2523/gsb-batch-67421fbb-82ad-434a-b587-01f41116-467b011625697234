#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Pipeline 去重表路由 + 监控入库计数的本地集成测试。

使用本地 MariaDB/MySQL 构造样例数据，不访问真实招标网站。
测试覆盖：
  1. 江苏/浙江爬虫从各自独立表加载去重键（山东仍从 bidding_info 加载，且保留域名/日期收窄）。
  2. 数据库去重命中、唯一键冲突、字段校验失败三种情况都不增加监控入库计数。
  3. 并发累加 items_stored 不丢失更新；爬虫异常结束时已入库行数仍保留。

运行前提（环境变量）：
    DB_HOST, DB_PORT, DB_USER, DB_PASSWORD, DB_NAME
未提供时默认连接 127.0.0.1:3306 的 bidding_db（可用 DB_TEST_* 覆盖）。

    python -m unittest tests.test_pipeline_dedup_and_monitor -v
"""
import os
import sys
import threading
import unittest
import datetime

# 让 `bidding_spider` 包可被导入
SPIDER_ROOT = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    'scrapy_spider', 'bidding_spider')
sys.path.insert(0, SPIDER_ROOT)

import pymysql  # noqa: E402

from bidding_spider import pipelines as pipelines_module  # noqa: E402
from bidding_spider.monitor_db import SpiderMonitorDB, reset_monitor  # noqa: E402


TEST_TABLES = ('bidding_info', 'jiangsu_bidding_info', 'zhejiang_bidding_info')

DB_CONFIG = {
    'host': os.getenv('DB_TEST_HOST', os.getenv('DB_HOST', '127.0.0.1')),
    'port': int(os.getenv('DB_TEST_PORT', os.getenv('DB_PORT', 3306))),
    'user': os.getenv('DB_TEST_USER', os.getenv('DB_USER', 'bidding_user')),
    'password': os.getenv('DB_TEST_PASSWORD', os.getenv('DB_PASSWORD', 'test_password')),
    'database': os.getenv('DB_TEST_NAME', os.getenv('DB_NAME', 'bidding_db')),
    'charset': 'utf8mb4',
    'autocommit': True,
}

TODAY = datetime.datetime.now().strftime('%Y-%m-%d')


def monitor_db_config():
    """监控模块使用 DictCursor 读取字段名，测试配置需保持一致。"""
    cfg = dict(DB_CONFIG)
    cfg['cursorclass'] = pymysql.cursors.DictCursor
    return cfg


class FakeSpider:
    """最小化 Scrapy Spider 替身，只提供 name / monitor / monitor_run_id。"""

    def __init__(self, name):
        self.name = name
        self.monitor = None
        self.monitor_run_id = None
        self.logger = _NullLogger()


class _NullLogger:
    def info(self, *a, **k):
        pass

    def debug(self, *a, **k):
        pass

    def warning(self, *a, **k):
        pass

    def error(self, *a, **k):
        pass


class FakeItem(dict):
    """ItemAdapter 可直接处理 dict。"""


def get_conn():
    return pymysql.connect(**DB_CONFIG)


def ensure_schema():
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            for table in TEST_TABLES:
                cur.execute(pipelines_module.TABLE_DDL_TEMPLATE.format(table_name=table))
            cur.execute("SHOW TABLES LIKE 'spider_run_logs'")
            if not cur.fetchone():
                raise unittest.SkipTest('spider_run_logs 不存在，请先执行建表脚本')
        conn.commit()
    finally:
        conn.close()


def truncate_all():
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            for table in TEST_TABLES:
                cur.execute(f"TRUNCATE TABLE {table}")
            # spider_run_logs 被 spider_timeout_logs 外键引用，TRUNCATE 不允许；
            # 先删除子表行再清空父表
            cur.execute("DELETE FROM spider_timeout_logs")
            cur.execute("DELETE FROM spider_run_logs")
        conn.commit()
    finally:
        conn.close()


def make_pipeline():
    pipeline = pipelines_module.MariaDBPipeline(dict(DB_CONFIG))
    return pipeline


def open_pipeline(pipeline, spider):
    pipeline.open_spider(spider)


class _DbTestCase(unittest.TestCase):
    """提供插入/计数等公共数据库辅助方法。"""

    @classmethod
    def setUpClass(cls):
        ensure_schema()

    def setUp(self):
        truncate_all()
        reset_monitor()

    def _insert(self, table, name, date, source, url, category='招标公告'):
        conn = get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"INSERT INTO {table} (project_name, publish_date, detail_url, project_source,"
                    f" project_category, crawl_time) VALUES (%s,%s,%s,%s,%s,NOW())",
                    (name, date, url, source, category))
            conn.commit()
        finally:
            conn.close()

    def _count(self, table):
        conn = get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM {table}")
                return cur.fetchone()[0]
        finally:
            conn.close()


class PipelineDedupRoutingTests(_DbTestCase):

    # ---- 加载策略按目标表路由 ----
    def test_jiangsu_loads_keys_from_its_own_table(self):
        self._insert('jiangsu_bidding_info', '江苏项目A', TODAY, '省级',
                     'http://jsggzy.jszwfw.gov.cn/detail/1')
        pipeline = make_pipeline()
        pipeline.conn = get_conn()
        pipeline.cursor = pipeline.conn.cursor()
        spider = FakeSpider('jiangsu_post')
        pipeline.load_existing_keys(spider)
        key = pipeline.generate_item_key('江苏项目A', TODAY, '省级')
        self.assertIn(key, pipeline.seen_keys,
                      '江苏爬虫应从 jiangsu_bidding_info 加载去重键')
        # 该键不应出现在 bidding_info（验证不是从错误表加载的）
        self.assertEqual(self._count('bidding_info'), 0)
        pipeline.conn.close()

    def test_zhejiang_loads_keys_from_its_own_table(self):
        self._insert('zhejiang_bidding_info', '浙江项目A', TODAY, '省级',
                     'https://ggzy.zj.gov.cn/detail/1')
        pipeline = make_pipeline()
        pipeline.conn = get_conn()
        pipeline.cursor = pipeline.conn.cursor()
        spider = FakeSpider('zhejiang_post')
        pipeline.load_existing_keys(spider)
        key = pipeline.generate_item_key('浙江项目A', TODAY, '省级')
        self.assertIn(key, pipeline.seen_keys)
        self.assertEqual(self._count('bidding_info'), 0)
        pipeline.conn.close()

    def test_jiangsu_does_not_load_shandong_table_keys(self):
        # 山东表中的同名项目不应污染江苏爬虫的内存去重键
        self._insert('bidding_info', '山东项目A', TODAY, '省级',
                     'http://www.ccgp-shandong.gov.cn/detail/1')
        pipeline = make_pipeline()
        pipeline.conn = get_conn()
        pipeline.cursor = pipeline.conn.cursor()
        spider = FakeSpider('jiangsu_post')
        pipeline.load_existing_keys(spider)
        key = pipeline.generate_item_key('山东项目A', TODAY, '省级')
        self.assertNotIn(key, pipeline.seen_keys)
        pipeline.conn.close()

    def test_shandong_still_loads_from_bidding_info_with_narrowing(self):
        # 今日 + 指定域名：应加载
        self._insert('bidding_info', '山东今日项目', TODAY, '省级',
                     'http://www.ccgp-shandong.gov.cn/detail/1')
        # 非今日：应被日期条件收窄过滤
        old_date = (datetime.datetime.now() - datetime.timedelta(days=10)).strftime('%Y-%m-%d')
        self._insert('bidding_info', '山东历史项目', old_date, '省级',
                     'http://www.ccgp-shandong.gov.cn/detail/2')
        # 非指定域名：应被域名条件/二次校验过滤
        self._insert('bidding_info', '其他域名项目', TODAY, '省级',
                     'http://example.com/detail/3')

        pipeline = make_pipeline()
        pipeline.conn = get_conn()
        pipeline.cursor = pipeline.conn.cursor()
        spider = FakeSpider('sd_post')
        pipeline.load_existing_keys(spider)

        self.assertIn(pipeline.generate_item_key('山东今日项目', TODAY, '省级'),
                      pipeline.seen_keys)
        self.assertNotIn(pipeline.generate_item_key('山东历史项目', old_date, '省级'),
                         pipeline.seen_keys)
        self.assertNotIn(pipeline.generate_item_key('其他域名项目', TODAY, '省级'),
                         pipeline.seen_keys)
        pipeline.conn.close()

    def test_load_strategy_sql_uses_target_table(self):
        # 直接断言生成的 SQL 指向目标表，而不是硬编码 bidding_info
        pipeline = make_pipeline()
        pipeline.conn = get_conn()
        pipeline.cursor = pipeline.conn.cursor()
        captured = {}

        original_execute = pipeline.cursor.execute

        def spy_execute(sql, *args, **kwargs):
            if 'SELECT' in sql and 'project_name' in sql:
                captured['sql'] = sql
            return original_execute(sql, *args, **kwargs)

        pipeline.cursor.execute = spy_execute
        pipeline.load_existing_keys(FakeSpider('zhejiang_post'))
        self.assertIn('FROM zhejiang_bidding_info', captured['sql'])
        self.assertNotIn('FROM bidding_info', captured['sql'])
        pipeline.conn.close()

    # ---- 插入路由 ----
    def test_jiangsu_insert_goes_to_its_table(self):
        pipeline = make_pipeline()
        pipeline.conn = get_conn()
        pipeline.cursor = pipeline.conn.cursor()
        spider = FakeSpider('jiangsu_post')
        item = FakeItem(project_name='江苏新项目', publish_date=TODAY, project_source='省级',
                        detail_url='http://jsggzy.jszwfw.gov.cn/detail/9',
                        project_category='招标公告')
        pipeline.process_item(item, spider)
        self.assertEqual(self._count('jiangsu_bidding_info'), 1)
        self.assertEqual(self._count('bidding_info'), 0)
        pipeline.conn.close()


class MonitorCounterTests(_DbTestCase):
    def setUp(self):
        super().setUp()

    def _read_stored(self, run_id):
        conn = get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT items_stored, status, items_crawled FROM spider_run_logs WHERE id=%s",
                            (run_id,))
                return cur.fetchone()
        finally:
            conn.close()

    def _start_run(self, monitor, name='jiangsu_post'):
        return monitor.start_run(name)

    def _attach_monitor(self, pipeline, spider, monitor, run_id):
        spider.monitor = monitor
        spider.monitor_run_id = run_id
        pipeline.monitor = monitor
        pipeline.monitor_run_id = None

    def test_db_duplicate_before_insert_does_not_count(self):
        # 先手动插入一行，模拟“当日已有项目”
        self._insert('jiangsu_bidding_info', '重复项目', TODAY, '省级',
                     'http://jsggzy.jszwfw.gov.cn/detail/1')

        monitor = SpiderMonitorDB(monitor_db_config(), use_pool=False)
        run_id = self._start_run(monitor)
        self.assertIsNotNone(run_id)

        pipeline = make_pipeline()
        open_pipeline(pipeline, FakeSpider('jiangsu_post'))
        spider = FakeSpider('jiangsu_post')
        self._attach_monitor(pipeline, spider, monitor, run_id)

        item = FakeItem(project_name='重复项目', publish_date=TODAY, project_source='省级',
                        detail_url='http://jsggzy.jszwfw.gov.cn/detail/1',
                        project_category='招标公告')
        pipeline.process_item(item, spider)

        # 内存键在 open_spider 时已加载，应直接内存去重；为验证数据库去重路径，
        # 清空内存后再走一次
        pipeline.seen_keys = pipelines_module.ScalableBloomFilter(
            initial_capacity=1000, error_rate=0.001)
        pipeline.process_item(item, spider)

        stored = self._read_stored(run_id)[0]
        self.assertEqual(stored, 0, '数据库去重命中不得增加入库计数')
        pipeline.close_spider(spider)
        monitor.close()

    def test_unique_conflict_does_not_count(self):
        monitor = SpiderMonitorDB(monitor_db_config(), use_pool=False)
        run_id = self._start_run(monitor)

        pipeline = make_pipeline()
        spider = FakeSpider('jiangsu_post')
        self._attach_monitor(pipeline, spider, monitor, run_id)
        pipeline.conn = get_conn()
        pipeline.cursor = pipeline.conn.cursor()

        # 绕过内存与数据库预检查，直接模拟插入瞬间命中唯一键（并发场景）
        self._insert('jiangsu_bidding_info', '并发重复项目', TODAY, '省级',
                     'http://jsggzy.jszwfw.gov.cn/detail/2')
        adapter = pipelines_module.ItemAdapter(
            FakeItem(project_name='并发重复项目', publish_date=TODAY, project_source='省级',
                     detail_url='http://jsggzy.jszwfw.gov.cn/detail/2', project_category='招标公告'))
        inserted = pipeline.insert_new_item(adapter, '并发重复项目', TODAY, '省级',
                                            'http://jsggzy.jszwfw.gov.cn/detail/2', spider)
        self.assertFalse(inserted, '唯一键冲突应返回 False（未插入）')
        # 计数由 process_item 在 inserted=True 时才累加，这里 inline 校验条件
        self.assertEqual(self._read_stored(run_id)[0], 0)
        pipeline.conn.close()
        monitor.close()

    def test_validation_failure_does_not_count(self):
        monitor = SpiderMonitorDB(monitor_db_config(), use_pool=False)
        run_id = self._start_run(monitor)

        pipeline = make_pipeline()
        spider = FakeSpider('jiangsu_post')
        self._attach_monitor(pipeline, spider, monitor, run_id)
        pipeline.conn = get_conn()
        pipeline.cursor = pipeline.conn.cursor()

        # 空项目名 / 空来源 / 非法日期都应被字段校验拦截
        bad_items = [
            FakeItem(project_name='', publish_date=TODAY, project_source='省级',
                     detail_url='http://jsggzy.jszwfw.gov.cn/detail/3'),
            FakeItem(project_name='缺来源', publish_date=TODAY, project_source='',
                     detail_url='http://jsggzy.jszwfw.gov.cn/detail/4'),
            FakeItem(project_name='坏日期', publish_date='not-a-date', project_source='省级',
                     detail_url='http://jsggzy.jszwfw.gov.cn/detail/5'),
        ]
        for item in bad_items:
            pipeline.process_item(item, spider)

        self.assertEqual(self._read_stored(run_id)[0], 0, '字段校验失败不得增加入库计数')
        self.assertEqual(self._count('jiangsu_bidding_info'), 0)
        pipeline.conn.close()
        monitor.close()

    def test_successful_inserts_increment_exactly(self):
        monitor = SpiderMonitorDB(monitor_db_config(), use_pool=False)
        run_id = self._start_run(monitor)

        pipeline = make_pipeline()
        open_pipeline(pipeline, FakeSpider('jiangsu_post'))
        spider = FakeSpider('jiangsu_post')
        self._attach_monitor(pipeline, spider, monitor, run_id)
        pipeline.cursor = pipeline.conn.cursor()

        n = 5
        for i in range(n):
            pipeline.process_item(
                FakeItem(project_name=f'新增项目{i}', publish_date=TODAY, project_source='省级',
                         detail_url=f'http://jsggzy.jszwfw.gov.cn/detail/new{i}',
                         project_category='招标公告'), spider)

        stored = self._read_stored(run_id)[0]
        self.assertEqual(stored, n)
        self.assertEqual(self._count('jiangsu_bidding_info'), n)
        pipeline.close_spider(spider)
        monitor.close()

    def test_process_item_unique_conflict_does_not_count(self):
        """走完整 process_item：清空内存键后插入已存在行，命中唯一约束也不计数。"""
        monitor = SpiderMonitorDB(monitor_db_config(), use_pool=False)
        run_id = self._start_run(monitor)

        pipeline = make_pipeline()
        spider = FakeSpider('jiangsu_post')
        self._attach_monitor(pipeline, spider, monitor, run_id)
        pipeline.conn = get_conn()
        pipeline.cursor = pipeline.conn.cursor()

        url = 'http://jsggzy.jszwfw.gov.cn/detail/conflict'
        self._insert('jiangsu_bidding_info', '并发重复项目', TODAY, '省级', url)

        # 让数据库去重预检查也“看不到”这条记录，强制走到 INSERT 命中唯一键：
        # 通过临时替换 check_database_duplicate 模拟并发窗口
        pipeline.check_database_duplicate = lambda *a, **k: False

        pipeline.process_item(
            FakeItem(project_name='并发重复项目', publish_date=TODAY, project_source='省级',
                     detail_url=url, project_category='招标公告'), spider)

        self.assertEqual(self._read_stored(run_id)[0], 0, '唯一键冲突不得增加入库计数')
        self.assertEqual(self._count('jiangsu_bidding_info'), 1)
        pipeline.conn.close()
        monitor.close()

    def test_shandong_process_item_insert_goes_to_bidding_info(self):
        monitor = SpiderMonitorDB(monitor_db_config(), use_pool=False)
        run_id = self._start_run(monitor, name='sd_post')

        pipeline = make_pipeline()
        spider = FakeSpider('sd_post')
        self._attach_monitor(pipeline, spider, monitor, run_id)
        pipeline.conn = get_conn()
        pipeline.cursor = pipeline.conn.cursor()

        pipeline.process_item(
            FakeItem(project_name='山东新项目', publish_date=TODAY, project_source='省级',
                     detail_url='http://www.ccgp-shandong.gov.cn/detail/sd1',
                     project_category='采购公告'), spider)

        self.assertEqual(self._count('bidding_info'), 1)
        self.assertEqual(self._count('jiangsu_bidding_info'), 0)
        self.assertEqual(self._count('zhejiang_bidding_info'), 0)
        self.assertEqual(self._read_stored(run_id)[0], 1)
        pipeline.conn.close()
        monitor.close()

    def test_concurrent_increment_no_lost_update(self):
        monitor = SpiderMonitorDB(monitor_db_config(), use_pool=False)
        run_id = self._start_run(monitor)

        workers = 8
        per_worker = 40
        barrier = threading.Barrier(workers)
        errors = []

        def worker():
            try:
                barrier.wait(timeout=10)
                for _ in range(per_worker):
                    monitor.increment_items_stored(run_id, 1)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(workers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60)

        self.assertFalse(errors, f'并发累加出现异常: {errors}')
        stored = self._read_stored(run_id)[0]
        self.assertEqual(stored, workers * per_worker,
                         '并发累加不得因读改写丢失更新')
        monitor.close()

    def test_abnormal_end_keeps_inserted_count(self):
        monitor = SpiderMonitorDB(monitor_db_config(), use_pool=False)
        run_id = self._start_run(monitor)

        for _ in range(3):
            monitor.increment_items_stored(run_id, 1)

        # 异常结束：status=failed，end_run 不传 items_stored
        monitor.end_run(run_id, status='failed', items_crawled=10, close_reason='异常退出')

        stored, status, crawled = self._read_stored(run_id)
        self.assertEqual(stored, 3, '异常结束时已插入行数仍应保留在运行记录中')
        self.assertEqual(status, 'failed')
        self.assertEqual(crawled, 10)
        monitor.close()

    def test_end_run_none_does_not_overwrite(self):
        monitor = SpiderMonitorDB(monitor_db_config(), use_pool=False)
        run_id = self._start_run(monitor)
        monitor.increment_items_stored(run_id, 7)
        monitor.end_run(run_id, status='success', items_crawled=7)
        self.assertEqual(self._read_stored(run_id)[0], 7)
        monitor.close()


if __name__ == '__main__':
    unittest.main(verbosity=2)
