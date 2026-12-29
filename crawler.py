import json
import time
import random
import uuid
import logging
import os
from pathlib import Path
from datetime import datetime, timedelta
from typing import List, Dict, Optional

import fin_land

try:
    from playwright.sync_api import TimeoutError as PlaywrightTimeoutError, sync_playwright
    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    PLAYWRIGHT_AVAILABLE = False
    PlaywrightTimeoutError = Exception

logger = logging.getLogger(__name__)

STEALTH_INIT_SCRIPT = """
Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
window.chrome = window.chrome || { runtime: {} };
Object.defineProperty(navigator, 'plugins', { get: () => [1, 2, 3, 4, 5] });
Object.defineProperty(navigator, 'languages', { get: () => ['ko-KR', 'ko', 'en-US', 'en'] });
"""


# ── JavaScript: fin.land API POST ─────────────────────────────────────────
JS_POST = """
async (args) => {
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), args.timeoutMs || 15000);
    try {
        const r = await fetch(args.path, {
            method: "POST",
            headers: {"Content-Type": "application/json", "Accept": "application/json"},
            body: JSON.stringify(args.body),
            signal: controller.signal
        });
        if (!r.ok) return {ok: false, status: r.status};
        return {ok: true, data: await r.json()};
    } catch (e) {
        return {ok: false, status: 0};
    } finally {
        clearTimeout(timeoutId);
    }
}
"""


class PageFetchError(Exception):
    """재시도 후에도 페이지 요청이 실패함. status 0은 네트워크/타임아웃/평가 오류."""

    def __init__(self, status: int):
        super().__init__(f"page fetch failed (status={status})")
        self.status = status


class _TooManyFailedCombos(Exception):
    """실패 조합이 허용 비율을 넘어 남은 조합을 시도할 필요가 없음."""


class _CrawlBlocked(Exception):
    """네이버가 접속을 연속으로 제한해 더 요청하지 않고 멈춰야 함."""


class NaverRealEstateCrawler:
    REGIONS_FILE = Path(__file__).resolve().parent / "data" / "regions.json"
    SCAN_STATE_FILE = Path(__file__).resolve().parent / "logs" / "fin_scan_state.json"

    REGIONS = {
        "서울특별시": {
            "code": "1100000000",
            "lat": 37.5665,
            "lng": 126.9780,
            "districts": {
                "강남구": {"code": "1168000000", "lat": 37.5172, "lng": 127.0473},
                "강동구": {"code": "1174000000", "lat": 37.5300, "lng": 127.1237},
                "강북구": {"code": "1130500000", "lat": 37.6395, "lng": 127.0255},
                "서초구": {"code": "1165000000", "lat": 37.4837, "lng": 127.0324},
                "송파구": {"code": "1171000000", "lat": 37.5145, "lng": 127.1059},
                "마포구": {"code": "1144000000", "lat": 37.5638, "lng": 126.9084},
                "용산구": {"code": "1117000000", "lat": 37.5326, "lng": 126.9905},
                "종로구": {"code": "1111000000", "lat": 37.5807, "lng": 126.9828},
                "중구": {"code": "1114000000", "lat": 37.5637, "lng": 126.9975},
                "광진구": {"code": "1121500000", "lat": 37.5363, "lng": 127.0880},
                "성동구": {"code": "1120000000", "lat": 37.5634, "lng": 127.0369},
                "동대문구": {"code": "1123000000", "lat": 37.5742, "lng": 127.0395},
                "중랑구": {"code": "1126000000", "lat": 37.6063, "lng": 127.0930},
                "성북구": {"code": "1129000000", "lat": 37.5900, "lng": 127.0165},
                "도봉구": {"code": "1132000000", "lat": 37.6686, "lng": 127.0466},
                "노원구": {"code": "1135000000", "lat": 37.6543, "lng": 127.0568},
                "은평구": {"code": "1138000000", "lat": 37.6176, "lng": 126.9227},
                "서대문구": {"code": "1141000000", "lat": 37.5791, "lng": 126.9368},
                "양천구": {"code": "1147000000", "lat": 37.5171, "lng": 126.8663},
                "강서구": {"code": "1150000000", "lat": 37.5509, "lng": 126.8495},
                "구로구": {"code": "1153000000", "lat": 37.4952, "lng": 126.8877},
                "금천구": {"code": "1154500000", "lat": 37.4565, "lng": 126.8954},
                "관악구": {"code": "1162000000", "lat": 37.4784, "lng": 126.9516},
                "동작구": {"code": "1159000000", "lat": 37.5124, "lng": 126.9395},
                "영등포구": {"code": "1156000000", "lat": 37.5264, "lng": 126.8963},
            },
        },
        "경기도": {
            "code": "4100000000",
            "lat": 37.2750,
            "lng": 127.0094,
            "districts": {
                "광명시": {"code": "4121000000", "lat": 37.4785, "lng": 126.8644},
                "광주시": {"code": "4161000000", "lat": 37.4291, "lng": 127.2552},
                "과천시": {"code": "4129000000", "lat": 37.4289, "lng": 126.9882},
                "구리시": {"code": "4131000000", "lat": 37.5936, "lng": 127.1298},
                "군포시": {"code": "4141000000", "lat": 37.3615, "lng": 126.9349},
                "김포시": {"code": "4157000000", "lat": 37.6156, "lng": 126.7158},
                "성남시": {"code": "4113500000", "lat": 37.4386, "lng": 127.1378},
                "수원시": {"code": "4111500000", "lat": 37.2636, "lng": 127.0286},
                "시흥시": {"code": "4139000000", "lat": 37.3799, "lng": 126.8032},
                "안산시 상록구": {"code": "4127100000", "lat": 37.3154, "lng": 126.8597},
                "용인시": {"code": "4117300000", "lat": 37.2411, "lng": 127.1776},
                "안양시": {"code": "4113700000", "lat": 37.3943, "lng": 126.9568},
                "안산시 단원구": {"code": "4127300000", "lat": 37.3217, "lng": 126.8309},
                "안성시": {"code": "4155000000", "lat": 37.0078, "lng": 127.2800},
                "양주시": {"code": "4163000000", "lat": 37.7849, "lng": 127.0458},
                "여주시": {"code": "4167000000", "lat": 37.2983, "lng": 127.6370},
                "오산시": {"code": "4137000000", "lat": 37.1499, "lng": 127.0775},
                "의왕시": {"code": "4143000000", "lat": 37.3449, "lng": 126.9690},
                "이천시": {"code": "4150000000", "lat": 37.2809, "lng": 127.4429},
                "화성시": {"code": "4159000000", "lat": 37.1996, "lng": 126.8314},
                "고양시": {"code": "4128500000", "lat": 37.6584, "lng": 126.8320},
                "부천시": {"code": "4119500000", "lat": 37.5035, "lng": 126.7660},
                "파주시": {"code": "4148000000", "lat": 37.7599, "lng": 126.7802},
                "평택시": {"code": "4122000000", "lat": 36.9925, "lng": 127.1127},
                "포천시": {"code": "4165000000", "lat": 37.8948, "lng": 127.2007},
                "하남시": {"code": "4145000000", "lat": 37.5393, "lng": 127.2149},
                "남양주시": {"code": "4136000000", "lat": 37.6360, "lng": 127.2165},
                "의정부시": {"code": "4115000000", "lat": 37.7381, "lng": 127.0338},
                "동두천시": {"code": "4125000000", "lat": 37.9031, "lng": 127.0605},
            },
        },
        "인천광역시": {
            "code": "2800000000",
            "lat": 37.4563,
            "lng": 126.7052,
            "districts": {
                "연수구": {"code": "2817700000", "lat": 37.4103, "lng": 126.6784},
                "남동구": {"code": "2818500000", "lat": 37.4468, "lng": 126.7314},
                "부평구": {"code": "2823700000", "lat": 37.4927, "lng": 126.7228},
                "서구": {"code": "2826000000", "lat": 37.5452, "lng": 126.6762},
            },
        },
        "부산광역시": {
            "code": "2600000000",
            "lat": 35.1796,
            "lng": 129.0756,
            "districts": {
                "해운대구": {"code": "2635000000", "lat": 35.1631, "lng": 129.1636},
                "수영구": {"code": "2638000000", "lat": 35.1453, "lng": 129.1130},
                "남구": {"code": "2623000000", "lat": 35.1367, "lng": 129.0843},
                "부산진구": {"code": "2614000000", "lat": 35.1629, "lng": 129.0530},
                "동래구": {"code": "2626000000", "lat": 35.1983, "lng": 129.0860},
            },
        },
        "대구광역시": {
            "code": "2700000000",
            "lat": 35.8714,
            "lng": 128.6014,
            "districts": {
                "수성구": {"code": "2720000000", "lat": 35.8579, "lng": 128.6298},
                "달서구": {"code": "2729000000", "lat": 35.8298, "lng": 128.5326},
                "중구": {"code": "2711000000", "lat": 35.8694, "lng": 128.6063},
            },
        },
        "대전광역시": {
            "code": "3000000000",
            "lat": 36.3504,
            "lng": 127.3845,
            "districts": {
                "서구": {"code": "3017000000", "lat": 36.3553, "lng": 127.3834},
                "유성구": {"code": "3020000000", "lat": 36.3625, "lng": 127.3565},
                "중구": {"code": "3011000000", "lat": 36.3253, "lng": 127.4214},
            },
        },
        "광주광역시": {
            "code": "2900000000",
            "lat": 35.1595,
            "lng": 126.8526,
            "districts": {
                "서구": {"code": "2914000000", "lat": 35.1525, "lng": 126.8898},
                "남구": {"code": "2915500000", "lat": 35.1326, "lng": 126.9023},
                "북구": {"code": "2917000000", "lat": 35.1847, "lng": 126.9121},
            },
        },
        "울산광역시": {
            "code": "3100000000",
            "lat": 35.5384,
            "lng": 129.3114,
            "districts": {
                "남구": {"code": "3114000000", "lat": 35.5364, "lng": 129.3343},
                "북구": {"code": "3117000000", "lat": 35.5824, "lng": 129.3612},
            },
        },
        "세종특별자치시": {
            "code": "3600000000",
            "lat": 36.4800,
            "lng": 127.2890,
            "districts": {
                "세종특별자치시": {"code": "3600000000", "lat": 36.4800, "lng": 127.2890},
            },
        },
        "강원특별자치도": {
            "code": "4200000000",
            "lat": 37.8228,
            "lng": 128.1555,
            "districts": {
                "강원특별자치도": {"code": "4200000000", "lat": 37.8228, "lng": 128.1555},
            },
        },
        "충청북도": {
            "code": "4300000000",
            "lat": 36.6357,
            "lng": 127.4917,
            "districts": {
                "충청북도": {"code": "4300000000", "lat": 36.6357, "lng": 127.4917},
            },
        },
        "충청남도": {
            "code": "4400000000",
            "lat": 36.5184,
            "lng": 126.8000,
            "districts": {
                "충청남도": {"code": "4400000000", "lat": 36.5184, "lng": 126.8000},
            },
        },
        "전북특별자치도": {
            "code": "5200000000",
            "lat": 35.7175,
            "lng": 127.1530,
            "districts": {
                "전북특별자치도": {"code": "5200000000", "lat": 35.7175, "lng": 127.1530},
            },
        },
        "전라남도": {
            "code": "4600000000",
            "lat": 34.8161,
            "lng": 126.4630,
            "districts": {
                "전라남도": {"code": "4600000000", "lat": 34.8161, "lng": 126.4630},
            },
        },
        "경상북도": {
            "code": "4700000000",
            "lat": 36.5760,
            "lng": 128.5056,
            "districts": {
                "경상북도": {"code": "4700000000", "lat": 36.5760, "lng": 128.5056},
            },
        },
        "경상남도": {
            "code": "4800000000",
            "lat": 35.4606,
            "lng": 128.2132,
            "districts": {
                "경상남도": {"code": "4800000000", "lat": 35.4606, "lng": 128.2132},
            },
        },
        "제주특별자치도": {
            "code": "5000000000",
            "lat": 33.4996,
            "lng": 126.5312,
            "districts": {
                "제주특별자치도": {"code": "5000000000", "lat": 33.4996, "lng": 126.5312},
            },
        },
    }

    if REGIONS_FILE.exists():
        REGIONS = json.loads(REGIONS_FILE.read_text(encoding="utf-8"))

    PAGE_RETRY_DELAYS = (2, 5, 15)
    RATE_LIMIT_RETRY_DELAYS = (30, 60, 120)
    MAX_FAILED_COMBO_RATIO = 0.2
    MIN_LIVE_CRAWL_RATIO = float((os.getenv("MIN_LIVE_CRAWL_RATIO") or "0.5").strip())
    MAX_CONSECUTIVE_BLOCKS = 3
    MAX_PAGES_PER_DISTRICT = 1500
    REQUEST_INTERVAL = 0.15
    BROWSER_USER_AGENT = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/122.0.0.0 Safari/537.36"
    )

    def __init__(self, db):
        self.db = db
        self.last_crawl_stats = {"failed_combos": 0, "total_combos": 0}
        self._scanned: Dict[str, str] = {}
        self._blocks = 0

    def _fetch_page(self, page, path: str, body: Dict):
        """API를 한 번 호출해 result를 반환한다. 429·5xx·네트워크 오류는 대기 후 재시도한다."""
        args = {"path": path, "body": body, "timeoutMs": 15000}
        attempt = 0
        while True:
            try:
                response = page.evaluate(JS_POST, args) or {}
            except Exception:
                response = {"ok": False, "status": 0}

            data = response.get("data") or {}
            if response.get("ok") and data.get("isSuccess") and data.get("result") is not None:
                self._blocks = 0
                return data["result"]

            status = int(response.get("status") or 0)
            if status == 429:
                delays = self.RATE_LIMIT_RETRY_DELAYS
            elif status == 0 or status >= 500:
                delays = self.PAGE_RETRY_DELAYS
            else:
                delays = ()

            if attempt >= len(delays):
                if status in (403, 429):
                    self._blocks += 1
                    if self._blocks >= self.MAX_CONSECUTIVE_BLOCKS:
                        raise _CrawlBlocked(status)
                raise PageFetchError(status)
            logger.warning("요청 재시도 대기 %s초 (status=%s)", delays[attempt], status)
            time.sleep(delays[attempt])
            attempt += 1

    def _verify_existing(self, page, existing: List[Dict]) -> List[Dict]:
        """저장된 급매가 아직 올라와 있는지 묶어서 확인하고 현재 가격을 반영한다.

        응답에 없는 매물은 내려간 것이다. 요청이 실패한 묶음은 확인하지 못했으므로 그대로 둔다.
        """
        kept = []
        for start in range(0, len(existing), fin_land.SUMMARY_BATCH):
            rows = existing[start:start + fin_land.SUMMARY_BATCH]
            self.last_crawl_stats["total_combos"] += 1
            try:
                found = self._fetch_page(
                    page, fin_land.SUMMARIES_PATH,
                    fin_land.summaries_body([row["article_no"] for row in rows]),
                )
            except PageFetchError as exc:
                logger.warning("기존 급매 확인 실패 (묶음 %s, status=%s)", start, exc.status)
                self.last_crawl_stats["failed_combos"] += 1
                kept.extend(rows)
                continue
            alive = {str(article["articleNumber"]): article for article in found}
            for row in rows:
                article = alive.get(row["article_no"])
                if article and fin_land.is_urgent(fin_land.description_of(article)):
                    kept.append(fin_land.refresh_listing(row, article))
            time.sleep(self.REQUEST_INTERVAL)
        return kept

    def _collect_new(self, page, code: str, cutoff: str, listed: set, dropped: set) -> List[Dict]:
        """구 하나를 최신순으로 읽어 새 급매를 모은다. 한 쪽이 모두 cutoff 이전이면 멈춘다.

        같은 집 묶음은 대표 매물이 급매일 때 한 건으로 센다(예전 목록과 같은 기준). 이미 저장된
        매물이 있으면 그것을 남기고, 기준에서 벗어난 저장 매물은 dropped에 넣는다.
        """
        articles, last_info, seed = [], None, None
        for _ in range(self.MAX_PAGES_PER_DISTRICT):
            result = self._fetch_page(page, fin_land.LIST_PATH, fin_land.list_body(code, last_info, seed))
            groups = [g for g in map(fin_land.group_articles, result.get("list") or []) if g]
            for group in groups:
                representative = group[0]
                numbers = list(dict.fromkeys(str(article["articleNumber"]) for article in group))
                known = [number for number in numbers if number in listed]
                if not fin_land.is_urgent(fin_land.description_of(representative)):
                    dropped.update(known)
                elif known:
                    dropped.update(known[1:])
                else:
                    listed.add(numbers[0])
                    articles.append(representative)
            newest = max((fin_land.confirmed_on(a) for group in groups for a in group), default="")
            if not result.get("hasNextPage") or newest < cutoff:
                return articles
            last_info, seed = result.get("lastInfo"), result.get("seed")
            time.sleep(self.REQUEST_INTERVAL)
        logger.warning("구 %s: 최대 페이지 수에 도달", code)
        raise PageFetchError(0)

    def _load_scan_dates(self) -> Dict[str, str]:
        try:
            return json.loads(self.SCAN_STATE_FILE.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}

    def _save_scan_dates(self):
        """저장까지 성공한 뒤에만 부른다. 실패한 구는 예전 날짜가 남아 다음에 그 뒤부터 읽는다."""
        if not self._scanned:
            return
        try:
            self.SCAN_STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
            temp = self.SCAN_STATE_FILE.with_suffix(".tmp")
            temp.write_text(json.dumps({**self._load_scan_dates(), **self._scanned}), encoding="utf-8")
            temp.replace(self.SCAN_STATE_FILE)
        except OSError:
            logger.exception("구별 수집 날짜 저장 실패 (다음 크롤링은 마지막 성공일부터 읽음)")

    @staticmethod
    def _cutoff(since: Optional[str]) -> str:
        """지난 수집일부터 다시 읽는다. 그날 크롤링 뒤에 올라온 매물을 놓치지 않기 위해서다."""
        return str(since)[:10] if since else ""

    def _crawl_with_playwright(self) -> List[Dict]:
        """기존 급매 확인 + 구별 새 급매 수집. 반환값은 현재 급매 전체 목록이다."""
        self.last_crawl_stats = {"failed_combos": 0, "total_combos": 0}
        self._scanned, self._blocks = {}, 0
        if not PLAYWRIGHT_AVAILABLE:
            return []

        existing = self.db.get_latest_live_listings()
        last_success = (self.db.get_last_successful_live_crawl() or {}).get("crawled_at")
        scan_dates = self._load_scan_dates() if existing else {}
        if not existing:
            last_success = None
        today = datetime.now().strftime("%Y-%m-%d")
        districts = [
            (region_name, name, info, code)
            for region_name, region in self.REGIONS.items()
            for name, info in region["districts"].items()
            for code in info.get("codes") or [info["code"]]  # 구가 나뉜 시는 구 코드 목록
        ]
        batches = -(-len(existing) // fin_land.SUMMARY_BATCH)
        planned = batches + len(districts)
        listings: List[Dict] = []

        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(
                    headless=True,
                    args=[
                        "--disable-blink-features=AutomationControlled",
                        "--disable-dev-shm-usage",
                        "--disable-gpu",
                    ],
                )
                context = browser.new_context(
                    user_agent=self.BROWSER_USER_AGENT,
                    viewport={"width": 1365, "height": 900},
                    locale="ko-KR",
                    extra_http_headers={
                        "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
                    },
                )
                page = context.new_page()
                page.set_default_timeout(60000)
                page.add_init_script(STEALTH_INIT_SCRIPT)
                page.goto(fin_land.HOME_URL, wait_until="domcontentloaded", timeout=45000)

                listings = self._verify_existing(page, existing)
                logger.info("기존 급매 확인: %s개 중 %s개 유지", len(existing), len(listings))

                listed = {row["article_no"] for row in listings}
                dropped: set = set()
                for index, (region_name, name, info, code) in enumerate(districts, 1):
                    self.last_crawl_stats["total_combos"] += 1
                    cutoff = self._cutoff(scan_dates.get(code) or last_success)
                    try:
                        found = self._collect_new(page, code, cutoff, listed, dropped)
                    except PageFetchError as exc:
                        logger.warning("새 급매 수집 실패 (%s, status=%s)", name, exc.status)
                        self.last_crawl_stats["failed_combos"] += 1
                        if self.last_crawl_stats["failed_combos"] > self.MAX_FAILED_COMBO_RATIO * planned:
                            raise _TooManyFailedCombos()
                        continue
                    listings += [fin_land.to_listing(a, region_name, name, info) for a in found]
                    self._scanned[code] = today
                    logger.info("[%s/%s] %s %s: 새 급매 %s개",
                                index, len(districts), region_name, name, len(found))
                    time.sleep(self.REQUEST_INTERVAL)

                listings = [row for row in listings if row["article_no"] not in dropped]
                browser.close()
        except _CrawlBlocked as exc:
            logger.error("네이버가 접속을 제한해 크롤링을 중단 (status=%s)", exc)
            self._mark_incomplete(planned)
            return []
        except _TooManyFailedCombos:
            logger.error("실패한 요청이 %.0f%%를 넘어 크롤링을 조기 중단", self.MAX_FAILED_COMBO_RATIO * 100)
            self._mark_incomplete(planned)
            return []
        except Exception as e:
            logger.error(f"Playwright 크롤링 실패: {e}")
            self._mark_incomplete(planned)
            return []

        logger.info(f"급매 크롤링 완료: {len(listings)}개 급매 수집")
        return listings

    def _mark_incomplete(self, planned: int):
        """중단된 크롤링이 성공으로 저장되지 않도록 전체를 실패로 센다."""
        self._scanned = {}
        self.last_crawl_stats["failed_combos"] = planned
        self.last_crawl_stats["total_combos"] = planned

    def generate_demo_data(self) -> List[Dict]:
        """급매 전용 데모 데이터 생성."""
        rng = random.Random(42)

        property_types = ["상가", "업무", "토지"]
        raw_codes_by_type = {"상가": "OBYG", "업무": "SGJT", "토지": "TJ"}
        trade_types = ["매매", "전세", "월세"]

        price_cfg = {
            "상가": {"매매": (3, 60), "전세": (2, 30), "월세": (100, 1500)},
            "업무": {"매매": (4, 80), "전세": (3, 50), "월세": (120, 1800)},
            "토지": {"매매": (5, 200), "전세": (0.5, 2), "월세": (30, 300)},
        }

        areas_by_type = {
            "상가": ["33㎡", "49㎡", "66㎡", "99㎡", "132㎡"],
            "업무": ["49㎡", "66㎡", "99㎡", "132㎡", "165㎡"],
            "토지": ["330㎡", "495㎡", "660㎡", "990㎡", "1320㎡"],
        }

        shop_sfx = ["상가", "근린상가", "로드샵", "주상복합상가"]
        office_sfx = ["오피스", "업무타워", "지식산업센터", "오피스동"]
        land_sfx = ["토지", "대지", "잡종지", "계획관리"]

        urgent_descs = [
            "급매!! 시세보다 저렴하게 내놓습니다. 빠른 협의 가능.",
            "급처분 — 급한 사정으로 시세 이하 판매합니다.",
            "이사 일정으로 인한 급매물입니다. 즉시 입주 가능.",
            "투자 목적 급처, 협의 가능합니다.",
            "급매! 손해보고 파는 매물입니다. 연락 주세요.",
            "급처 — 내놓은 지 3일 이내 계약 원합니다.",
            "가격 내렸습니다. 급하게 처분합니다.",
            "시세 대비 급매가, 즉시 입주 가능한 급매물.",
        ]

        all_tags_pool = ["역세권", "신축", "대단지", "주차가능", "남향", "학세권", "숲세권"]
        commercial_tags = ["무권리", "코너", "대로변", "권리금 확인"]
        land_zones = ["계획관리", "자연녹지", "준주거", "일반상업", "제2종일반주거"]
        land_categories = ["대지", "잡종지", "전", "답", "임야"]
        urgent_tag_types = ["급매", "가격인하"]

        def make_building_name(rng, ptype, short):
            if ptype == "상가":
                sfx = rng.choice(shop_sfx)
                n = rng.randint(1, 8)
                return f"{short} {n}번가 {sfx}"
            if ptype == "업무":
                sfx = rng.choice(office_sfx)
                n = rng.randint(1, 6)
                return f"{short} {n}지구 {sfx}"
            sfx = rng.choice(land_sfx)
            n = rng.randint(1, 999)
            return f"{short} {n}번지 {sfx}"

        listings = []
        article_id = 1_000_000

        for region_name, region_info in self.REGIONS.items():
            for district_name, d_info in region_info["districts"].items():
                n = rng.randint(8, 25)
                for _ in range(n):
                    ptype = rng.choice(property_types)
                    ttype = rng.choice(trade_types)

                    lo, hi = price_cfg[ptype][ttype]
                    if ttype == "월세":
                        deposit = rng.randint(500, 5000)
                        monthly = rng.randint(int(lo), int(hi))
                        price = f"{deposit:,}만/{monthly}만"
                    else:
                        val = rng.uniform(lo, hi)
                        bil = int(val)
                        chun = int((val - bil) * 10) * 1000
                        price = f"{bil}억" + (f" {chun:,}만" if chun else "")

                    max_floor = {"상가": 20, "업무": 30, "토지": 1}.get(ptype, 10)
                    floor_n = rng.randint(1, max_floor)
                    total_f = rng.randint(floor_n, max_floor)

                    urgent_tag = rng.choice(urgent_tag_types)
                    tags = [urgent_tag]
                    for t in rng.sample(all_tags_pool, k=rng.randint(0, 3)):
                        tags.append(t)
                    if ptype in {"상가", "업무"} and rng.random() < 0.5:
                        tags.append(rng.choice(commercial_tags))
                    if ptype == "토지":
                        tags.extend([rng.choice(land_zones), rng.choice(land_categories)])

                    desc = rng.choice(urgent_descs)
                    short = district_name.replace("구", "").replace("시", "")
                    name = make_building_name(rng, ptype, short)
                    area_pool = areas_by_type.get(ptype, ["59㎡", "84㎡"])
                    area = rng.choice(area_pool)

                    lat = d_info["lat"] + rng.uniform(-0.025, 0.025)
                    lng = d_info["lng"] + rng.uniform(-0.025, 0.025)

                    article_id += 1
                    days_ago = rng.randint(0, 45)
                    conf_date = (datetime.now() - timedelta(days=days_ago)).strftime("%Y%m%d")

                    listings.append(
                        {
                            "article_no": str(article_id),
                            "region": region_name,
                            "district": district_name,
                            "property_type": ptype,
                            "raw_property_code": raw_codes_by_type.get(ptype),
                            "trade_type": ttype,
                            "price": price,
                            "area": area,
                            "floor": f"{floor_n}/{total_f}",
                            "building_name": name,
                            "description": desc,
                            "is_urgent": True,
                            "tags": tags,
                            "confirmed_date": conf_date,
                            "latitude": lat,
                            "longitude": lng,
                            "naver_url": None,
                            "area_m2": float(area.rstrip("㎡")),
                            "land_use_zone": rng.choice(land_zones) if ptype == "토지" else None,
                            "land_category": rng.choice(land_categories) if ptype == "토지" else None,
                            "road_access": rng.choice(["대로변", "도로접면", "코너/다중접면"]) if ptype != "업무" or rng.random() < 0.4 else None,
                            "premium_info": rng.choice(["무권리", "권리금 확인", None]) if ptype == "상가" else None,
                            "estimated_yield_rate": round(rng.uniform(4.5, 11.5), 2) if ttype == "월세" else None,
                            "price_drop_rate": round(rng.uniform(1.0, 12.0), 1) if urgent_tag == "가격인하" else None,
                        }
                    )

        return listings

    def crawl_all(self) -> Dict:
        """크롤링 후 결과 dict를 반환한다. 항상 failed_combos/total_combos를 포함한다."""
        result = dict(self._crawl_and_persist())
        result.update(self.last_crawl_stats)
        return result

    def _too_many_failed_combos(self) -> bool:
        stats = self.last_crawl_stats
        total = stats.get("total_combos") or 0
        return bool(total) and stats.get("failed_combos", 0) / total > self.MAX_FAILED_COMBO_RATIO

    def _crawl_and_persist(self) -> Dict:
        session_id = str(uuid.uuid4())[:8]
        all_listings = []
        source = "naver"
        allow_demo_fallback = os.getenv("ALLOW_DEMO_FALLBACK", "false").strip().lower() in {"1", "true", "yes", "on"}
        logger.info("급매 전용 크롤링 시작 (Playwright)...")
        all_listings = self._crawl_with_playwright()

        if not all_listings:
            if allow_demo_fallback:
                logger.warning("라이브 크롤링 데이터 없음 → 데모 데이터 폴백 사용")
                all_listings = self.generate_demo_data()
                source = "demo"
                urgent_count = len(all_listings)

                def persist_degraded_crawl():
                    self.db.insert_listings(all_listings, session_id)
                    self.db.log_crawl(session_id, len(all_listings), urgent_count, "degraded", source)
                    return {"total": len(all_listings), "urgent": urgent_count, "source": source, "status": "degraded"}

                result = self._with_db_reconnect("degraded crawl persistence", persist_degraded_crawl)
                logger.warning(f"급매 크롤링 폴백 완료: {len(all_listings)}개 [출처: {source}, status=degraded]")
                return result

            logger.error("라이브 크롤링 데이터 없음: 데모 폴백 비활성화 상태. 기존 데이터 유지")

            def persist_failed_crawl():
                self.db.log_crawl(session_id, 0, 0, "failed", source)
                return {"total": 0, "urgent": 0, "source": source, "status": "failed"}

            return self._with_db_reconnect("failed crawl logging", persist_failed_crawl)

        def persist_live_crawl():
            if self._too_many_failed_combos():
                logger.error(
                    "실패한 조합이 너무 많아 이번 크롤링을 실패 처리: failed=%s total=%s (허용 %.0f%%)",
                    self.last_crawl_stats["failed_combos"],
                    self.last_crawl_stats["total_combos"],
                    self.MAX_FAILED_COMBO_RATIO * 100,
                )
                self.db.log_crawl(session_id, len(all_listings), len(all_listings), "failed", source)
                return {"total": len(all_listings), "urgent": len(all_listings), "source": source, "status": "failed"}

            previous_live = self.db.get_last_successful_live_crawl()
            previous_total = int((previous_live or {}).get("total_count") or 0)
            previous_session_id = (previous_live or {}).get("session_id")
            if (
                previous_total
                and previous_session_id
                and hasattr(self.db, "count_commercial_listings_for_session")
            ):
                previous_commercial_total = self.db.count_commercial_listings_for_session(previous_session_id)
                if previous_commercial_total:
                    previous_total = previous_commercial_total
                else:
                    logger.warning(
                        "직전 성공 크롤링 세션에 상업용 매물이 없어 라이브 수량 안전장치 기준에서 제외: previous_session=%s previous_total=%s",
                        previous_session_id,
                        previous_total,
                    )
                    previous_total = 0
            min_allowed = int(previous_total * self.MIN_LIVE_CRAWL_RATIO) if previous_total else 0

            if previous_total and len(all_listings) < min_allowed:
                logger.error(
                    "라이브 크롤링 결과가 비정상적으로 적음: current=%s, previous=%s, min_allowed=%s",
                    len(all_listings),
                    previous_total,
                    min_allowed,
                )
                self.db.log_crawl(session_id, len(all_listings), len(all_listings), "failed", source)
                return {"total": len(all_listings), "urgent": len(all_listings), "source": source, "status": "failed"}

            urgent_count = len(all_listings)
            self.db.insert_listings(all_listings, session_id)
            self.db.log_crawl(session_id, len(all_listings), urgent_count, "success", "naver")
            self._save_scan_dates()
            return {"total": len(all_listings), "urgent": urgent_count, "source": source, "status": "success"}

        result = self._with_db_reconnect("live crawl persistence", persist_live_crawl)

        if result.get("status") == "success":
            logger.info(f"급매 크롤링 완료: {len(all_listings)}개 급매 [출처: {source}]")
        return result

    def _with_db_reconnect(self, label: str, operation):
        for attempt in range(1, 3):
            try:
                return operation()
            except Exception as exc:
                is_transient = (
                    hasattr(self.db, "is_transient_connection_error")
                    and self.db.is_transient_connection_error(exc)
                )
                if not is_transient or attempt >= 2:
                    raise

                logger.warning(
                    "%s failed after a transient database connection error; reconnecting and retrying: %s",
                    label,
                    exc,
                )
                if hasattr(self.db, "reconnect"):
                    self.db.reconnect()
                time.sleep(2)
