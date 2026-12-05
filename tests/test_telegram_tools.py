"""텔레그램 자유 질문용 Hermes 도구 (공개 API → 간결한 JSON)."""

import sys
import unittest
import urllib.error
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import telegram_tools as tools  # noqa: E402

DISTRICTS = [
    {"region": "서울특별시", "district": "송파구"},
    {"region": "서울특별시", "district": "중구"},
    {"region": "부산광역시", "district": "중구"},
    {"region": "경기도", "district": "성남시 분당구"},
]


def listing(no, **extra):
    row = {
        "article_no": no, "building_name": "헬리오시티", "region": "서울특별시", "district": "송파구",
        "area": "84A", "floor": "10/35", "trade_type": "매매", "property_type": "아파트",
        "price": "20억", "price_sort_value": 200000, "bargain_discount": None, "price_cut_count": 0,
        "first_seen_at": "2026-11-17T09:14:42", "naver_url": f"https://n.test/{no}",
        "description": "급매", "tags": "[]", "latitude": 37.5,
    }
    row.update(extra)
    return row


class FakeSite:
    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def __call__(self, path, params=None):
        self.calls.append((path, dict(params or {})))
        value = self.routes.get(path)
        if value is None:
            raise urllib.error.HTTPError(path, 404, "not found", None, None)
        if isinstance(value, Exception):
            raise value
        return value(params) if callable(value) else value


class SearchListingsTest(unittest.TestCase):
    def test_resolves_place_and_price_into_api_filters(self):
        site = FakeSite({"/api/listings": {"total": 1, "bargain_count": 1, "listings": [
            listing("1", bargain_discount=0.152, price_cut_count=2)]}})
        result = tools.search_listings(
            {"place": "송파", "max_price": "20억", "bargain_only": True, "sort": "price-asc", "limit": 5},
            fetch=site, districts=DISTRICTS,
        )
        params = site.calls[0][1]
        self.assertEqual(params["region"], "서울특별시")
        self.assertEqual(params["district"], "송파구")
        self.assertEqual(params["max_price"], 200000)
        self.assertEqual(params["bargain_only"], "true")
        self.assertEqual(params["sort_by"], "price-asc")
        item = result["items"][0]
        self.assertEqual(item["discount_vs_complex_pct"], 15.2)
        self.assertEqual(item["price_cuts"], 2)
        self.assertNotIn("latitude", item)
        self.assertEqual(result["total"], 1)

    def test_region_name_disambiguates_same_district_name(self):
        site = FakeSite({"/api/listings": {"total": 0, "listings": []}})
        tools.search_listings({"place": "부산 중구"}, fetch=site, districts=DISTRICTS)
        self.assertEqual(site.calls[0][1]["region"], "부산광역시")
        self.assertEqual(site.calls[0][1]["district"], "중구")

    def test_region_only_place_filters_by_region(self):
        site = FakeSite({"/api/listings": {"total": 0, "listings": []}})
        tools.search_listings({"place": "경기"}, fetch=site, districts=DISTRICTS)
        self.assertEqual(site.calls[0][1]["region"], "경기도")
        self.assertNotIn("district", site.calls[0][1])

    def test_unknown_place_returns_error_without_calling_site(self):
        site = FakeSite({})
        result = tools.search_listings({"place": "화성"}, fetch=site, districts=DISTRICTS)
        self.assertIn("error", result)
        self.assertEqual(site.calls, [])

    def test_bad_price_returns_error(self):
        result = tools.search_listings({"max_price": "많이"}, fetch=FakeSite({}), districts=DISTRICTS)
        self.assertIn("error", result)

    def test_limit_is_capped(self):
        site = FakeSite({"/api/listings": {"total": 0, "listings": []}})
        tools.search_listings({"limit": 999}, fetch=site, districts=DISTRICTS)
        self.assertEqual(site.calls[0][1]["per_page"], tools.MAX_LIMIT)

    def test_site_down_returns_error(self):
        site = FakeSite({"/api/listings": OSError("down")})
        self.assertIn("error", tools.search_listings({}, fetch=site, districts=DISTRICTS))


class ComplexSummaryTest(unittest.TestCase):
    def test_summarizes_areas_bargains_and_history(self):
        site = FakeSite({
            "/api/listings": {"listings": [listing("1")]},
            "/api/complex": {
                "region": "서울특별시", "district": "송파구", "building_name": "헬리오시티",
                "stats": {"current_count": 83, "week_ago_count": 97, "bargain_count": 1, "price_down_ratio": 0.05},
                "areas": [{"area": "84A", "median": 245000, "prices": [{"value": 230000}, {"value": 250000}]}],
                "listings": [listing("1", is_bargain=True, bargain_discount=0.12), listing("2", is_bargain=False)],
                "history": [{"date": f"2026-11-{d:02d}", "total_count": d, "price_down_count": 1} for d in range(1, 31)],
            },
        })
        result = tools.complex_summary({"name": "헬리오시티"}, fetch=site)
        self.assertEqual(site.calls[1][1], {"district": "송파구", "building_name": "헬리오시티"})
        self.assertEqual(result["listings_now"], 83)
        self.assertEqual(result["listings_week_ago"], 97)
        self.assertEqual(result["areas"][0], {"area": "84A", "count": 2, "median": "24억 5,000",
                                              "min": "23억", "max": "25억"})
        self.assertEqual([b["article_no"] for b in result["bargains"]], ["1"])
        self.assertEqual(len(result["daily_counts"]), tools.HISTORY_DAYS)

    def test_unknown_complex(self):
        site = FakeSite({"/api/listings": {"listings": []}})
        self.assertIn("error", tools.complex_summary({"name": "없는단지"}, fetch=site))


class ListingDetailTest(unittest.TestCase):
    def test_combines_history_and_fair_price(self):
        site = FakeSite({
            "/api/listings/1/history": {"listing": listing("1"), "events": [
                {"observed_at": "2026-11-17T09:00:00", "price": "21억", "change_pct": None},
                {"observed_at": "2026-11-20T09:00:00", "price": "20억", "change_pct": -4.8},
            ], "insight": {"cut_count": 1}},
            "/api/listings/1/fair-price": {"available": True, "rank": 2, "count": 5,
                                           "negotiation": {"level": "some"}, "points": [1, 2]},
        })
        result = tools.listing_detail({"article_no": "1"}, fetch=site)
        self.assertEqual(result["listing"]["building"], "헬리오시티")
        self.assertEqual(result["price_events"][1], {"date": "2026-11-20", "price": "20억", "change_pct": -4.8})
        self.assertEqual(result["fair_price"]["rank"], 2)
        self.assertNotIn("points", result["fair_price"])

    def test_missing_listing(self):
        self.assertIn("error", tools.listing_detail({"article_no": "9"}, fetch=FakeSite({})))

    def test_requires_article_no(self):
        self.assertIn("error", tools.listing_detail({}, fetch=FakeSite({})))


class MarketOverviewTest(unittest.TestCase):
    def test_top_districts_filtered_by_region(self):
        site = FakeSite({
            "/api/crawl-status": {"last_crawl": {"crawled_at": "2026-12-05T09:14:46+09:00", "total_count": 28868}},
            "/api/region-stats": [
                {"region": "서울특별시", "district": "송파구", "total": 700, "price_down_count": 20},
                {"region": "부산광역시", "district": "중구", "total": 900, "price_down_count": 5},
                {"region": "서울특별시", "district": "중구", "total": 100, "price_down_count": 1},
            ],
            "/api/hero-insight": {"building_movers": [{"building_name": "A", "district": "송파구", "label": "🔥"}]},
        })
        result = tools.market_overview({"place": "서울"}, fetch=site, districts=DISTRICTS)
        self.assertEqual(result["last_crawl"]["listings"], 28868)
        self.assertEqual([d["district"] for d in result["districts"]], ["송파구", "중구"])
        self.assertEqual(result["building_movers"][0]["building_name"], "A")


class DisappearedTest(unittest.TestCase):
    def test_filters_by_district_and_bargain(self):
        items = [
            {"article_no": "1", "district": "송파구", "region": "서울특별시", "was_bargain": True, "building_name": "A",
             "days_listed": 3, "price": "10억", "disappeared_at": "2026-12-05T09:13:00", "reappeared_at": None},
            {"article_no": "2", "district": "송파구", "region": "서울특별시", "was_bargain": False},
            {"article_no": "3", "district": "중구", "region": "부산광역시", "was_bargain": True},
        ]
        site = FakeSite({"/api/disappeared": {"days": 7, "total": 3, "bargain_total": 2, "items": items}})
        result = tools.disappeared(
            {"place": "송파", "days": 7, "bargain_only": True}, fetch=site, districts=DISTRICTS)
        self.assertEqual(site.calls[0][1], {"days": 7, "limit": 500, "region": "서울특별시",
                                            "district": "송파구", "bargain_only": "true"})
        self.assertEqual([i["article_no"] for i in result["items"]], ["1"])
        self.assertEqual(result["matched"], 1)


class WeeklyReportTest(unittest.TestCase):
    def test_returns_text(self):
        site = FakeSite({"/api/weekly-report": "주간 리포트"})
        self.assertEqual(tools.weekly_report({}, fetch=site), {"report": "주간 리포트"})


class ToolSpecTest(unittest.TestCase):
    def test_every_tool_has_schema_and_handler(self):
        names = [spec["name"] for spec in tools.TOOL_SPECS]
        self.assertEqual(len(names), len(set(names)))
        for spec in tools.TOOL_SPECS:
            self.assertTrue(spec["name"].startswith("real_estate_"))
            self.assertEqual(spec["parameters"]["type"], "object")
            self.assertTrue(callable(spec["handler"]))

    def test_manifest_declares_every_tool(self):
        # Hermes는 plugin.yaml provides_tools에 없는 도구를 검증에서 거부한다
        manifest = (ROOT / "integrations" / "hermes" / "real-estate" / "plugin.yaml").read_text(encoding="utf-8")
        declared = manifest.split("provides_tools:", 1)[1].split()
        declared = [token for token in declared if token != "-"]
        self.assertEqual(sorted(declared), sorted(spec["name"] for spec in tools.TOOL_SPECS))


if __name__ == "__main__":
    unittest.main()
