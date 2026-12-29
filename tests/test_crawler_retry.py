"""실패 비율에 따른 크롤링 성공·실패 판정. (요청 재시도는 test_fin_land.py)"""

import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import crawler as crawler_module  # noqa: E402


class CrawlAllFailedRatioTest(unittest.TestCase):
    def _crawl_all(self, failed, total):
        db = mock.Mock()
        db.get_last_successful_live_crawl.return_value = None
        crawler = crawler_module.NaverRealEstateCrawler(db)
        listings = [{
            "article_no": "9", "region": "서울특별시", "district": "강남구",
            "property_type": "상가", "raw_property_code": "OBYG", "trade_type": "매매",
            "price": "5억", "area": "84", "floor": "3/10", "building_name": "건물9",
            "description": "", "is_urgent": True, "tags": ["급매"], "confirmed_date": "",
            "latitude": 1, "longitude": 2, "naver_url": "",
        }]

        def fake_crawl():
            crawler.last_crawl_stats = {"failed_combos": failed, "total_combos": total}
            return listings

        with mock.patch.object(crawler, "_crawl_with_playwright", side_effect=fake_crawl):
            return db, crawler.crawl_all()

    def test_crawl_all_fails_when_failed_ratio_exceeds_20_percent(self):
        db, result = self._crawl_all(3, 10)
        self.assertEqual(result["status"], "failed")
        self.assertEqual((result["failed_combos"], result["total_combos"]), (3, 10))
        db.insert_listings.assert_not_called()
        self.assertEqual(db.log_crawl.call_args.args[3:], ("failed", "naver"))

    def test_crawl_all_succeeds_at_exactly_20_percent(self):
        db, result = self._crawl_all(2, 10)
        self.assertEqual(result["status"], "success")
        self.assertEqual((result["failed_combos"], result["total_combos"]), (2, 10))
        db.insert_listings.assert_called_once()

    def test_crawl_all_empty_result_still_reports_combo_counts(self):
        db = mock.Mock()
        crawler = crawler_module.NaverRealEstateCrawler(db)

        def fake_crawl():
            crawler.last_crawl_stats = {"failed_combos": 9, "total_combos": 9}
            return []

        with mock.patch.object(crawler, "_crawl_with_playwright", side_effect=fake_crawl), \
                mock.patch.dict("os.environ", {"ALLOW_DEMO_FALLBACK": "false"}):
            result = crawler.crawl_all()
        self.assertEqual(result["status"], "failed")
        self.assertEqual((result["failed_combos"], result["total_combos"]), (9, 9))


if __name__ == "__main__":
    unittest.main()
