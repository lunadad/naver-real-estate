"""새 네이버 부동산(fin.land.naver.com) 수집: 변환 규칙, 기존 급매 확인, 최신순 수집."""

import json
import os
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import crawler as crawler_module  # noqa: E402
import fin_land  # noqa: E402
from database import Database  # noqa: E402
from fin_fakes import FakeFinPage, FakePlaywright, article, group, known  # noqa: E402

REGIONS = {
    "서울특별시": {"districts": {
        "강남구": {"code": "111", "lat": 37.5, "lng": 127.0},
        "서초구": {"code": "222", "lat": 37.4, "lng": 127.2},
    }}
}


SIX = {"서울특별시": {"districts": {
    f"구{code}": {"code": code, "lat": 37.5, "lng": 127.0} for code in ("111", "222", "333", "444", "555", "666")
}}}


class RulesTest(unittest.TestCase):
    def test_urgent_ignores_spaces(self):
        for text in ("급매 남향", "주인 급 매 로얄층", "급  매", "초급매"):
            self.assertTrue(fin_land.is_urgent(text), text)
        for text in ("신축급, 서울대병원 인접", "고급 아파트", "", None):
            self.assertFalse(fin_land.is_urgent(text), text)

    def test_price_matches_stored_format(self):
        self.assertEqual(fin_land.format_price(article(1, deal=2_450_000_000)), "24억 5,000")
        self.assertEqual(fin_land.format_price(article(1, deal=2_500_000_000)), "25억")
        self.assertEqual(fin_land.format_price(article(1, trade="B1", warranty=95_000_000)), "9,500")
        self.assertEqual(
            fin_land.format_price(article(1, trade="B2", warranty=100_000_000, rent=500_000)), "1억/50")

    def test_tags_by_type(self):
        self.assertEqual(fin_land.build_tags(article(1, age=16, floor="1/10")), ["급매"])  # 토지
        self.assertEqual(fin_land.build_tags(article(1, kind="D05", desc="급매 테라스", age=16)),
                         ["급매", "25년이내", "테라스"])

    def test_price_change_tag_keeps_old_meaning(self):
        # 예전 '가격인하'는 인상도 포함했다. 과거 통계와 이어지도록 같은 기준을 유지한다
        self.assertIn("가격인하", fin_land.build_tags(article(1, status=1)))
        self.assertNotIn("가격인하", fin_land.build_tags(article(1, status=0)))

    def test_age_tag_boundaries(self):
        expect = {2: "2년이내", 4: "4년이내", 10: "10년이내", 15: "15년이내", 25: "25년이내", 26: "25년이상"}
        for age, tag in expect.items():
            self.assertEqual(fin_land.age_tag(age), tag)
        self.assertIsNone(fin_land.age_tag(None))

    def _row(self, **fields):
        return fin_land.to_listing(article(7, **fields), "서울특별시", "강남구", {"lat": 1, "lng": 2})

    def test_land(self):
        row = self._row()
        self.assertEqual((row["property_type"], row["raw_property_code"], row["trade_type"]), ("토지", "TJ", "매매"))
        self.assertEqual((row["area"], row["area_m2"], row["floor"]), ("", 614.0, ""))
        self.assertEqual((row["latitude"], row["longitude"], row["confirmed_date"]), (37.1, 127.1, "20261224"))
        self.assertEqual(row["naver_url"], "https://fin.land.naver.com/articles/7")

    def test_commercial_house_shows_building_floors(self):
        row = self._row(kind="D05")
        self.assertEqual((row["property_type"], row["raw_property_code"]), ("업무", "SGJT"))
        self.assertEqual((row["area"], row["area_m2"], row["floor"]), ("", 614.0, "3/B1"))

    def test_officetel_presale_uses_contract_area(self):
        row = self._row(kind="B02")
        self.assertEqual((row["property_type"], row["raw_property_code"]), ("상가", "OBYG"))
        self.assertEqual((row["area"], row["area_m2"], row["floor"]), ("249B", 249.0, "3/10"))

    def test_missing_coordinates_fall_back(self):
        art = article(7)
        art["address"] = {}
        row = fin_land.to_listing(art, "r", "d", {"lat": 1, "lng": 2})
        self.assertEqual((row["latitude"], row["longitude"]), (1, 2))


class CrawlTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = Path(tmp.name) / "state.json"

    def crawl(self, page, existing=(), last="2026-12-23T09:16:00", regions=REGIONS):
        db = mock.Mock()
        db.get_latest_live_listings.return_value = list(existing)
        db.get_last_successful_live_crawl.return_value = {"crawled_at": last} if last else None
        crawler = crawler_module.NaverRealEstateCrawler(db)
        with mock.patch.object(crawler_module, "PLAYWRIGHT_AVAILABLE", True), \
                mock.patch.object(crawler_module, "sync_playwright", create=True,
                                  return_value=FakePlaywright(page)), \
                mock.patch.object(crawler_module.time, "sleep") as sleep, \
                mock.patch.object(type(crawler), "SCAN_STATE_FILE", self.state), \
                mock.patch.object(type(crawler), "REGIONS", regions):
            rows = crawler._crawl_with_playwright()
        self.delays = [c.args[0] for c in sleep.call_args_list if c.args[0] >= 2]
        return crawler, rows

    def nos(self, rows):
        return sorted(r["article_no"] for r in rows)

    def test_total_is_alive_existing_plus_new(self):
        page = FakeFinPage(alive=[article(1), article(2)],
                           lists={"111": [[group(article(10)), group(article(11, desc="남향"))]]})
        _, rows = self.crawl(page, [known(1), known(2), known(3)])
        self.assertEqual(self.nos(rows), ["1", "10", "2"])

    def test_existing_price_is_refreshed_and_identity_kept(self):
        page = FakeFinPage(alive=[article(1, deal=900_000_000, status=-1)])
        _, rows = self.crawl(page, [known(1, district="해운대구", tags=["급매", "방세개"])])
        self.assertEqual(rows[0]["price"], "9억")
        self.assertEqual(rows[0]["district"], "해운대구")
        self.assertEqual(rows[0]["tags"], ["급매", "방세개", "가격인하"])

    def test_existing_no_longer_urgent_is_dropped(self):
        page = FakeFinPage(alive=[article(1, desc="남향 로얄층"), article(2)])
        _, rows = self.crawl(page, [known(1), known(2)])
        self.assertEqual(self.nos(rows), ["2"])

    def test_verify_uses_batches_of_50(self):
        page = FakeFinPage(alive=[article(i) for i in range(120)])
        _, rows = self.crawl(page, [known(i) for i in range(120)])
        self.assertEqual(len(rows), 120)
        self.assertEqual([len(b) for b in page.batches], [50, 50, 20])

    def test_failed_verification_keeps_existing(self):
        page = FakeFinPage(alive=[], verify_status=503)
        crawler, rows = self.crawl(page, [known(1)])
        self.assertEqual(self.nos(rows), ["1"])
        self.assertEqual(crawler.last_crawl_stats["failed_combos"], 1)
        self.assertEqual(self.delays, [2, 5, 15])

    def test_only_urgent_representative_counts(self):
        # 예전 목록은 같은 집 묶음의 대표 매물이 급매일 때만 셌다. 과거 통계와 같은 기준을 쓴다
        page = FakeFinPage(lists={"111": [[group(article(1, desc="남향"), article(2)),
                                           group(article(5), article(6))]]})
        _, rows = self.crawl(page)
        self.assertEqual(self.nos(rows), ["5"])

    def test_known_article_dropped_when_representative_is_not_urgent(self):
        page = FakeFinPage(alive=[article(2)], lists={"111": [[group(article(1, desc="남향"), article(2))]]})
        _, rows = self.crawl(page, [known(2)])
        self.assertEqual(rows, [])

    def test_several_known_articles_of_one_home_count_once(self):
        page = FakeFinPage(alive=[article(2), article(3)],
                           lists={"111": [[group(article(3), article(2), article(3))]]})
        _, rows = self.crawl(page, [known(2), known(3)])
        self.assertEqual(self.nos(rows), ["3"])

    def test_known_article_in_another_district_scan_is_not_duplicated(self):
        page = FakeFinPage(lists={"111": [[group(article(1))]], "222": [[group(article(1))]]})
        _, rows = self.crawl(page)
        self.assertEqual(self.nos(rows), ["1"])

    def test_group_containing_known_article_adds_nothing(self):
        page = FakeFinPage(alive=[article(3)],
                           lists={"111": [[group(article(1), article(3))]]})
        _, rows = self.crawl(page, [known(3)])
        self.assertEqual(self.nos(rows), ["3"])

    def test_stops_after_page_older_than_cutoff(self):
        old = [group(article(20 + i, confirmed="2026-12-20")) for i in range(2)]
        page = FakeFinPage(lists={"111": [[group(article(1))], old, [group(article(99))]]})
        _, rows = self.crawl(page, [known(900)])
        self.assertEqual(page.list_calls["111"], 2)
        self.assertNotIn("99", self.nos(rows))

    def test_last_scan_day_is_read_again(self):
        # 지난 크롤링 뒤 같은 날 올라온 매물을 놓치지 않는다
        page = FakeFinPage(lists={"111": [[group(article(1, confirmed="2026-12-23"))], [group(article(2))]]})
        self.crawl(page, [known(900)])
        self.assertEqual(page.list_calls["111"], 2)

    def test_first_run_without_history_reads_everything(self):
        page = FakeFinPage(lists={"111": [[group(article(1, confirmed="2025-01-01"))], [group(article(2))]]})
        _, rows = self.crawl(page, last=None)
        self.assertEqual(self.nos(rows), ["1", "2"])

    def test_failed_district_is_counted_and_keeps_old_cutoff(self):
        page = FakeFinPage(lists={"111": [[group(article(1))]]}, list_status={"222": 503})
        crawler, _ = self.crawl(page, regions=SIX)
        self.assertEqual(crawler.last_crawl_stats["failed_combos"], 1)
        self.assertIn("111", crawler._scanned)
        self.assertNotIn("222", crawler._scanned)

    def test_saved_district_date_overrides_last_crawl(self):
        self.state.write_text(json.dumps({"111": "2026-12-10"}))
        page = FakeFinPage(lists={"111": [[group(article(1, confirmed="2026-12-12"))], [group(article(2))]]})
        self.crawl(page, [known(900)])
        self.assertEqual(page.list_calls["111"], 2)

    def test_repeated_rate_limit_aborts_crawl(self):
        page = FakeFinPage(alive=[], verify_status=429)
        crawler, rows = self.crawl(page, [known(i) for i in range(500)])
        self.assertEqual(rows, [])
        self.assertTrue(crawler._too_many_failed_combos())
        self.assertLessEqual(len(page.batches), 12)
        self.assertEqual(page.list_calls, {})

    def test_multi_code_city_reads_every_code_under_one_name(self):
        regions = {"경기도": {"districts": {"용인시": {"codes": ["111", "222"], "lat": 1, "lng": 2}}}}
        page = FakeFinPage(lists={"111": [[group(article(1))]], "222": [[group(article(2))]]})
        crawler, rows = self.crawl(page, regions=regions)
        self.assertEqual(self.nos(rows), ["1", "2"])
        self.assertEqual({r["district"] for r in rows}, {"용인시"})
        self.assertEqual(crawler.last_crawl_stats["total_combos"], 2)

    def test_429_then_success_waits_and_continues(self):
        page = FakeFinPage(lists={"111": [[group(article(1))]]}, list_status={"111": [429, 200]})
        crawler, rows = self.crawl(page)
        self.assertEqual(self.nos(rows), ["1"])
        self.assertEqual(self.delays, [30])
        self.assertEqual(crawler.last_crawl_stats["failed_combos"], 0)

    def test_retry_reason_is_logged(self):
        page = FakeFinPage(lists={"111": [[group(article(1))]]}, list_status={"111": [429, 200]})
        with self.assertLogs(crawler_module.logger, "WARNING") as logs:
            self.crawl(page)
        self.assertIn("status=429", logs.output[0])
        self.assertIn("30초", logs.output[0])

    def test_client_error_is_not_retried(self):
        page = FakeFinPage(list_status={"222": 400})
        crawler, _ = self.crawl(page, regions=SIX)
        self.assertEqual(self.delays, [])
        self.assertEqual(crawler.last_crawl_stats["failed_combos"], 1)

    def test_too_many_failed_districts_fails_whole_crawl(self):
        page = FakeFinPage(alive=[article(1)], list_status={"111": 400, "222": 400})
        crawler, rows = self.crawl(page, [known(1)])
        self.assertEqual(rows, [])
        self.assertTrue(crawler._too_many_failed_combos())
        self.assertEqual(crawler._scanned, {})

    def test_browser_crash_fails_whole_crawl(self):
        page = FakeFinPage(alive=[article(1)])
        page.goto = mock.Mock(side_effect=RuntimeError("crashed"))
        crawler, rows = self.crawl(page, [known(1)])
        self.assertEqual(rows, [])
        self.assertTrue(crawler._too_many_failed_combos())

    def test_paging_passes_cursor_and_seed(self):
        page = FakeFinPage(lists={"111": [[group(article(1))], [group(article(2))]]})
        self.crawl(page)
        second = [c for c in page.list_bodies if c["filter"]["legalDivisionNumbers"] == ["111"]][1]
        self.assertEqual(second["articlePagingRequest"]["lastInfo"], [1])
        self.assertEqual(second["articlePagingRequest"]["seed"], "seed")


class PersistTest(unittest.TestCase):
    def test_scan_dates_saved_only_after_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "logs" / "state.json"
            for previous, saved in ((1000, False), (1, True)):
                db = mock.Mock()
                db.get_last_successful_live_crawl.return_value = {"total_count": previous}
                crawler = crawler_module.NaverRealEstateCrawler(db)
                crawler._scanned = {"111": "2026-12-25"}
                with mock.patch.object(crawler, "_crawl_with_playwright", return_value=[{"article_no": "1"}]), \
                        mock.patch.object(type(crawler), "SCAN_STATE_FILE", state):
                    crawler.crawl_all()
                self.assertEqual(state.exists(), saved)
            self.assertEqual(json.loads(state.read_text()), {"111": "2026-12-25"})

    def test_latest_live_listings_come_from_last_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Database(db_path=os.path.join(tmp, "a.db"), skip_price_backfill=True)
            row = fin_land.to_listing(article(1), "서울특별시", "강남구", {"lat": 1, "lng": 2})
            db.insert_listings([row], "s1")
            db.log_crawl("s1", 1, 1, "success", "naver")
            db.log_crawl("s2", 0, 0, "failed", "naver")
            got = db.get_latest_live_listings()
            db.close()
        self.assertEqual([g["article_no"] for g in got], ["1"])
        self.assertEqual(got[0]["tags"], row["tags"])
        self.assertEqual((got[0]["area_m2"], got[0]["raw_property_code"]), (614.0, "TJ"))


if __name__ == "__main__":
    unittest.main()
