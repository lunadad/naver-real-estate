"""텔레그램 자유 질문용 Hermes 도구.

Hermes 에이전트가 "송파 20억 이하 진짜 급매 있어?" 같은 질문을 받으면 이 도구들로 공개
사이트 API를 읽고 답을 만든다. DB 비밀번호 없이 공개 API만 쓰고, 응답은 모델이 읽기 좋게
필요한 필드만 남긴 dict로 돌려준다. 표준 라이브러리만 사용한다(Hermes 플러그인이 import).
"""

import urllib.error
from typing import Callable, Dict, List, Optional

from deal_query import MAX_PRICE_LIMIT, format_manwon, load_districts, match_district, match_region, parse_price
from telegram_commands import fetch_site, find_complex

MAX_LIMIT = 20
DEFAULT_LIMIT = 10
HISTORY_DAYS = 14
MAX_DISAPPEARED_DAYS = 30
SORTS = ("recent", "price-asc", "price-desc")
OFFLINE = {"error": "사이트에 연결하지 못했습니다. 잠시 후 다시 시도해 주세요."}

# 모델이 잘못 해석하기 쉬운 지표를 도구 설명에 같이 실어 보낸다.
PRICE_DOWN_CAVEAT = (
    "'가격인하' 태그와 price_down 수치는 실제로는 가격 '변경'(인상 포함) 표시다. "
    "인하 여부는 price_cuts(인하 횟수)나 매물 상세의 가격 이력으로 판단할 것."
)


def _pct(fraction) -> Optional[float]:
    return round(fraction * 100, 1) if isinstance(fraction, (int, float)) else None


def _date(value) -> Optional[str]:
    return str(value)[:10] if value else None


def _limit(args: Dict, default: int = DEFAULT_LIMIT) -> int:
    try:
        return min(MAX_LIMIT, max(1, int(args.get("limit") or default)))
    except (TypeError, ValueError):
        return default


def _compact_listing(row: Dict) -> Dict:
    item = {
        "article_no": row.get("article_no"),
        "building": row.get("building_name"),
        "region": row.get("region"),
        "district": row.get("district"),
        "property_type": row.get("property_type"),
        "trade_type": row.get("trade_type"),
        "area": row.get("area"),
        "floor": row.get("floor"),
        "price": row.get("price"),
        "discount_vs_complex_pct": _pct(row.get("bargain_discount")),
        "price_cuts": row.get("price_cut_count"),
        "first_seen": _date(row.get("first_seen_at")),
        "url": row.get("naver_url"),
    }
    return {key: value for key, value in item.items() if value not in (None, "")}


def resolve_place(text: str, districts: List[Dict[str, str]]) -> Dict:
    """"송파", "부산 중구", "경기" → {region, district}. 못 찾으면 {"error": ...}."""
    tokens = (text or "").split()
    if not tokens:
        return {}
    region = None
    rest = []
    for token in tokens:
        found = match_region(token, districts) if region is None else None
        if found and not any(d["district"] == token for d in districts):
            region = found
        else:
            rest.append(token)
    if not rest:
        return {"region": region} if region else {"error": f"지역을 찾지 못했습니다: {text}"}
    hit = match_district(" ".join(rest), districts, region) or match_district(rest[0], districts, region)
    if not hit:
        return {"error": f"지역을 찾지 못했습니다: {text}"}
    return dict(hit)


def _place_params(args: Dict, districts: Optional[List[Dict[str, str]]]) -> Dict:
    place = (args.get("place") or "").strip()
    if not place:
        return {}
    return resolve_place(place, districts if districts is not None else load_districts())


def search_listings(args: Dict, *, fetch: Callable = fetch_site,
                    districts: Optional[List[Dict[str, str]]] = None) -> Dict:
    place = _place_params(args, districts)
    if "error" in place:
        return place
    params = {key: value for key, value in place.items() if value}
    if args.get("max_price"):
        max_price = parse_price(args["max_price"])
        if not max_price or max_price > MAX_PRICE_LIMIT:
            return {"error": f"가격 상한을 이해하지 못했습니다: {args['max_price']} (예: 20억, 15억5천)"}
        params["max_price"] = max_price
    for key in ("keyword", "trade_type", "property_type"):
        if args.get(key):
            params["search" if key == "keyword" else key] = str(args[key]).strip()
    for key in ("bargain_only", "price_down_only"):
        if args.get(key):
            params[key] = "true"
    sort = args.get("sort") if args.get("sort") in SORTS else "recent"
    params.update({"sort_by": sort, "per_page": _limit(args), "page": 1})
    try:
        result = fetch("/api/listings", params)
    except Exception:
        return OFFLINE
    return {
        "filters": {key: value for key, value in params.items() if key not in ("per_page", "page")},
        "total": result.get("total"),
        "bargain_count": result.get("bargain_count"),
        "type_counts": result.get("type_counts"),
        "items": [_compact_listing(row) for row in result.get("listings") or []],
    }


def _price_range(prices: List[Dict]) -> Dict:
    values = sorted(p["value"] for p in prices if isinstance(p.get("value"), (int, float)))
    if not values:
        return {}
    return {"min": format_manwon(values[0]), "max": format_manwon(values[-1])}


def complex_summary(args: Dict, *, fetch: Callable = fetch_site) -> Dict:
    name = (args.get("name") or "").strip()
    if not name:
        return {"error": "단지명이 필요합니다."}
    try:
        match = find_complex(name, (args.get("district") or "").strip(), fetch)
        if not match:
            return {"error": f"'{name}' 단지의 매물을 찾지 못했습니다 (최신 크롤링 기준)."}
        district, building = match
        data = fetch("/api/complex", {"district": district, "building_name": building})
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return {"error": f"'{name}' 단지 데이터를 찾지 못했습니다."}
        return OFFLINE
    except Exception:
        return OFFLINE
    stats = data.get("stats") or {}
    areas = []
    for area in data.get("areas") or []:
        entry = {"area": area.get("area"), "count": len(area.get("prices") or [])}
        if isinstance(area.get("median"), (int, float)):
            entry["median"] = format_manwon(area["median"])
        entry.update(_price_range(area.get("prices") or []))
        areas.append(entry)
    bargains = [row for row in data.get("listings") or [] if row.get("is_bargain")]
    bargains.sort(key=lambda row: row.get("bargain_discount") or 0, reverse=True)
    return {
        "building": data.get("building_name"),
        "region": data.get("region"),
        "district": data.get("district"),
        "listings_now": stats.get("current_count"),
        "listings_week_ago": stats.get("week_ago_count"),
        "bargain_count": stats.get("bargain_count"),
        "price_change_ratio_pct": _pct(stats.get("price_down_ratio")),
        "areas": areas,
        "bargains": [_compact_listing(row) for row in bargains[:5]],
        "daily_counts": [
            {"date": h.get("date"), "listings": h.get("total_count")}
            for h in (data.get("history") or [])[-HISTORY_DAYS:]
        ],
    }


def listing_detail(args: Dict, *, fetch: Callable = fetch_site) -> Dict:
    article_no = str(args.get("article_no") or "").strip()
    if not article_no.isdigit():
        return {"error": "매물번호(article_no, 숫자)가 필요합니다."}
    try:
        history = fetch(f"/api/listings/{article_no}/history")
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return {"error": f"매물 {article_no}을(를) 찾지 못했습니다. 이미 내려갔을 수 있습니다."}
        return OFFLINE
    except Exception:
        return OFFLINE
    result = {
        "listing": _compact_listing(history.get("listing") or {}),
        "insight": history.get("insight"),
        "price_events": [
            {"date": _date(e.get("observed_at")), "price": e.get("price"), "change_pct": e.get("change_pct")}
            for e in history.get("events") or []
        ],
    }
    try:
        fair = fetch(f"/api/listings/{article_no}/fair-price")
        result["fair_price"] = {key: value for key, value in fair.items() if key != "points"}
    except Exception:
        result["fair_price"] = None
    return result


def market_overview(args: Dict, *, fetch: Callable = fetch_site,
                    districts: Optional[List[Dict[str, str]]] = None) -> Dict:
    place = _place_params(args, districts)
    if "error" in place:
        return place
    try:
        status = fetch("/api/crawl-status")
        stats = fetch("/api/region-stats")
        hero = fetch("/api/hero-insight")
    except Exception:
        return OFFLINE
    rows = [
        row for row in stats or []
        if (not place.get("region") or row.get("region") == place["region"])
        and (not place.get("district") or row.get("district") == place["district"])
    ]
    rows.sort(key=lambda row: row.get("total") or 0, reverse=True)
    last = (status or {}).get("last_crawl") or {}
    return {
        "last_crawl": {"at": last.get("crawled_at"), "listings": last.get("total_count")},
        "districts": [
            {"region": r.get("region"), "district": r.get("district"), "listings": r.get("total"),
             "price_changed": r.get("price_down_count")}
            for r in rows[:_limit(args, MAX_LIMIT)]
        ],
        "building_movers": (hero or {}).get("building_movers") or [],
    }


def disappeared(args: Dict, *, fetch: Callable = fetch_site,
                districts: Optional[List[Dict[str, str]]] = None) -> Dict:
    place = _place_params(args, districts)
    if "error" in place:
        return place
    try:
        days = min(MAX_DISAPPEARED_DAYS, max(1, int(args.get("days") or 7)))
    except (TypeError, ValueError):
        days = 7
    params = {"days": days, "limit": 500, **{key: value for key, value in place.items() if value}}
    if args.get("bargain_only"):
        params["bargain_only"] = "true"
    try:
        data = fetch("/api/disappeared", params)
    except Exception:
        return OFFLINE
    # 서버가 거른 결과를 한 번 더 거른다 (필터를 모르는 옛 서버여도 결과가 섞이지 않게)
    items = [
        row for row in data.get("items") or []
        if (not place.get("region") or row.get("region") == place["region"])
        and (not place.get("district") or row.get("district") == place["district"])
        and (not args.get("bargain_only") or row.get("was_bargain"))
    ]
    keep = ("article_no", "building_name", "district", "area", "floor", "trade_type", "price",
            "was_bargain", "days_listed", "disappeared_at", "reappeared_at", "tag")
    return {
        "days": data.get("days") or days,
        "site_total": data.get("total"),
        "site_bargain_total": data.get("bargain_total"),
        "matched": len(items),
        "items": [{key: row.get(key) for key in keep if key in row} for row in items[:_limit(args)]],
    }


def weekly_report(args: Dict, *, fetch: Callable = fetch_site) -> Dict:
    try:
        return {"report": str(fetch("/api/weekly-report"))}
    except Exception:
        return OFFLINE


_PLACE = {"type": "string", "description": "지역. 시/도(서울, 경기, 부산) 또는 구/시(송파, 분당, 부산 중구)."}
_LIMIT = {"type": "integer", "description": f"돌려받을 최대 건수 (1~{MAX_LIMIT})."}

TOOL_SPECS = [
    {
        "name": "real_estate_search_listings",
        "description": (
            "네이버 부동산 급매 크롤링 데이터(최신 크롤링 1회분, 하루 1번 갱신)에서 매물을 검색한다. "
            "discount_vs_complex_pct는 같은 단지 면적당 중앙값보다 싼 정도(%)이고, 10~40%면 '진짜 급매'다. "
            + PRICE_DOWN_CAVEAT
        ),
        "parameters": {"type": "object", "properties": {
            "place": _PLACE,
            "keyword": {"type": "string", "description": "단지명이나 설명 검색어."},
            "max_price": {"type": "string", "description": "가격 상한 (예: 20억, 15억5천, 9000만)."},
            "trade_type": {"type": "string", "enum": ["매매", "전세", "월세"]},
            "property_type": {"type": "string", "description": "아파트, 오피스텔, 분양권 등."},
            "bargain_only": {"type": "boolean", "description": "진짜 급매(단지 중앙값보다 10~40% 저렴)만."},
            "price_down_only": {"type": "boolean", "description": "가격 변경 표시가 있는 매물만 (인상 포함)."},
            "sort": {"type": "string", "enum": list(SORTS), "description": "기본 recent."},
            "limit": _LIMIT,
        }},
        "handler": search_listings,
    },
    {
        "name": "real_estate_complex_summary",
        "description": (
            "아파트 단지 하나의 현황: 매물 수와 지난주 대비 변화, 면적별 호가 중앙값·범위, 진짜 급매, "
            "최근 14일 매물 수 추이. 단지명 일부만 줘도 된다."
        ),
        "parameters": {"type": "object", "properties": {
            "name": {"type": "string", "description": "단지명 (예: 헬리오시티)."},
            "district": {"type": "string", "description": "같은 이름 단지가 여럿일 때 구 이름."},
        }, "required": ["name"]},
        "handler": complex_summary,
    },
    {
        "name": "real_estate_listing_detail",
        "description": (
            "매물번호로 매물 하나의 가격 변동 이력과 적정가 판단(같은 면적 내 가격 순위, 중앙값 대비, "
            "협상 여지)을 본다. 매물번호는 검색 결과의 article_no."
        ),
        "parameters": {"type": "object", "properties": {
            "article_no": {"type": "string", "description": "네이버 매물번호."},
        }, "required": ["article_no"]},
        "handler": listing_detail,
    },
    {
        "name": "real_estate_market_overview",
        "description": (
            "마지막 크롤링 시각과 지역별 급매 매물 수(많은 순), 매물이 크게 늘거나 바뀐 단지 목록. "
            "'요즘 어디 급매가 많아?' 같은 질문에 쓴다. " + PRICE_DOWN_CAVEAT
        ),
        "parameters": {"type": "object", "properties": {"place": _PLACE, "limit": _LIMIT}},
        "handler": market_overview,
    },
    {
        "name": "real_estate_disappeared_listings",
        "description": (
            "최근 N일 사이 목록에서 사라진 매물 (팔렸거나 내려간 것으로 추정). was_bargain이면 진짜 급매였던 것, "
            "days_listed는 올라와 있던 일수. 거래 확정 정보는 아니다."
        ),
        "parameters": {"type": "object", "properties": {
            "place": _PLACE,
            "days": {"type": "integer", "description": "최근 며칠. 1, 7, 30일 단위로 올림된다 (기본 7)."},
            "bargain_only": {"type": "boolean", "description": "진짜 급매였던 것만."},
            "limit": _LIMIT,
        }},
        "handler": disappeared,
    },
    {
        "name": "real_estate_weekly_report",
        "description": "최근 1주 급매 시장 주간 리포트 원문 텍스트.",
        "parameters": {"type": "object", "properties": {}},
        "handler": weekly_report,
    },
]
