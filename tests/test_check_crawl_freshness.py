import unittest
from datetime import date, datetime, timedelta, timezone

from scripts.check_crawl_freshness import build_problems, crawled_today, target_day

TODAY = date(2026, 12, 2)


def status(crawled_at, state="success"):
    return {"last_crawl": {"crawled_at": crawled_at, "status": state}}


class CrawledTodayTest(unittest.TestCase):
    def test_today_kst_is_fresh(self):
        self.assertTrue(crawled_today(status("2026-12-02T09:14:46+09:00"), TODAY))

    def test_yesterday_is_stale(self):
        self.assertFalse(crawled_today(status("2026-12-01T15:10:00+09:00"), TODAY))

    def test_utc_time_converted_to_kst_date(self):
        # 12/1 16:00 UTC = 12/2 01:00 KST
        self.assertTrue(crawled_today(status("2026-12-01T16:00:00+00:00"), TODAY))

    def test_missing_or_failed_is_stale(self):
        self.assertFalse(crawled_today({}, TODAY))
        self.assertFalse(crawled_today(status("2026-12-02T09:00:00+09:00", "failed"), TODAY))
        self.assertFalse(crawled_today(status("not-a-date"), TODAY))


class TargetDayTest(unittest.TestCase):
    # GitHub 예약 실행은 몇 시간씩 밀린다 — 마지막 슬롯(16시)이 끝나기 전이면 전날을 검사한다
    KST = timezone(timedelta(hours=9))

    def test_after_last_slot_checks_today(self):
        self.assertEqual(target_day(datetime(2026, 12, 17, 19, 0, tzinfo=self.KST)), date(2026, 12, 17))

    def test_delayed_run_past_midnight_checks_yesterday(self):
        # 12/17 16:23 UTC = 12/18 01:23 KST — 12/18 크롤은 아직 시작 전
        self.assertEqual(target_day(datetime(2026, 12, 17, 16, 23, tzinfo=timezone.utc)), date(2026, 12, 17))

    def test_before_last_slot_checks_yesterday(self):
        self.assertEqual(target_day(datetime(2026, 12, 18, 10, 40, tzinfo=self.KST)), date(2026, 12, 17))


class BuildProblemsTest(unittest.TestCase):
    def test_reports_stale_and_unreachable_sites(self):
        responses = {
            "ok": status("2026-12-02T09:10:00+09:00"),
            "stale": status("2026-12-01T15:10:00+09:00"),
        }

        def fetch(url):
            if url == "down":
                raise OSError("timeout")
            return responses[url]

        problems = build_problems([("A", "ok"), ("B", "stale"), ("C", "down")], TODAY, fetch)
        self.assertEqual(len(problems), 2)
        self.assertIn("B: 오늘 크롤링 없음 (마지막 성공 12/01 15:10)", problems[0])
        self.assertIn("C: 상태 API 응답 없음", problems[1])

    def test_all_fresh_returns_empty(self):
        fresh = status("2026-12-02T10:00:00+09:00")
        self.assertEqual(build_problems([("A", "x")], TODAY, lambda url: fresh), [])


if __name__ == "__main__":
    unittest.main()
