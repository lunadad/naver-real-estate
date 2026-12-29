"""새 네이버 부동산(fin.land.naver.com) API의 요청 형식과 매물 변환 규칙.

2026-12-24 new.land.naver.com이 종료되어 급매(FASTSELL) 필터가 사라졌다. 예전 필터로 모은
상업용 매물 11,348건이 모두 "설명에서 공백을 뺀 뒤 '급매' 포함"과 일치해 같은 기준을 문구로 재현한다.
"""

import re
from typing import Dict, List, Optional

HOME_URL = "https://fin.land.naver.com/map"
LIST_PATH = "/front-api/v1/article/legalDivisionArticleList"
SUMMARIES_PATH = "/front-api/v1/article/summaries"
PAGE_SIZE = 30       # API 상한
SUMMARY_BATCH = 50   # 이보다 많이 보내면 앞의 50건만 돌려준다

# 새 코드 → (사이트 표시 이름, 예전 코드). 예전에 모으던 대상 그대로다:
# "업무"(SGJT)는 실제로 상가주택(D05), "상가"(OBYG)는 오피스텔 분양권(B02)이다.
PROPERTY_TYPES = {"E03": "토지", "D05": "업무", "B02": "상가"}
RAW_CODES = {"E03": "TJ", "D05": "SGJT", "B02": "OBYG"}
TRADE_TYPES = {"A1": "매매", "B1": "전세", "B2": "월세"}

_EMPTY_FILTERS = (
    "roomCount", "bathRoomCount", "optionTypes", "oneRoomShapeTypes", "moveInTypes",
    "floorTypes", "directionTypes", "parkingTypes", "entranceTypes",
)
_AGE_TAGS = ((2, "2년이내"), (4, "4년이내"), (10, "10년이내"), (15, "15년이내"), (25, "25년이내"))
_TEXT_TAGS = ("올수리", "복층", "테라스")
PRICE_CHANGE_TAG = "가격인하"


def list_body(district_code: str, last_info=None, seed: Optional[str] = None) -> Dict:
    """구 하나의 매물을 최신 확인일 순으로 요청한다."""
    filters = {key: [] for key in _EMPTY_FILTERS}
    filters.update(
        tradeTypes=list(TRADE_TYPES), realEstateTypes=list(PROPERTY_TYPES),
        filtersExclusiveSpace=False, hasArticlePhoto=False, isAuthorizedByOwner=False,
        hasArticle=False, legalDivisionNumbers=[district_code], legalDivisionType="GUN",
    )
    paging = {"size": PAGE_SIZE, "userChannelType": "PC", "articleSortType": "DATE_DESC",
              "lastInfo": last_info or []}
    if seed:
        paging["seed"] = seed
    return {"filter": filters, "articlePagingRequest": paging}


def summaries_body(article_numbers: List[str]) -> Dict:
    return {"articleNumbers": article_numbers, "userChannelType": "PC"}


def is_urgent(description: Optional[str]) -> bool:
    return "급매" in re.sub(r"\s", "", description or "")


def description_of(article: Dict) -> str:
    return (article.get("articleDetail") or {}).get("articleFeatureDescription") or ""


def confirmed_on(article: Dict) -> str:
    """확인일 'YYYY-MM-DD' (없으면 빈 문자열)."""
    return (article.get("verificationInfo") or {}).get("articleConfirmDate") or ""


def group_articles(group: Dict) -> List[Dict]:
    """같은 집으로 묶인 매물들. 대표 매물이 먼저 온다."""
    others = (group.get("duplicatedArticleInfo") or {}).get("articleInfoList") or []
    representative = group.get("representativeArticleInfo")
    return ([representative] if representative else []) + list(others)


def _manwon(won) -> str:
    value = int(won or 0) // 10000
    if not value:
        return ""
    eok, rest = divmod(value, 10000)
    if not eok:
        return f"{rest:,}"
    return f"{eok}억 {rest:,}" if rest else f"{eok}억"


def format_price(article: Dict) -> str:
    """기존 DB와 같은 표기: '24억 5,000', 월세는 '1억/50'."""
    price = article.get("priceInfo") or {}
    if article.get("tradeType") == "A1":
        return _manwon(price.get("dealPrice"))
    deposit = _manwon(price.get("warrantyPrice"))
    if article.get("tradeType") == "B2" and price.get("rentPrice"):
        return f"{deposit or 0}/{_manwon(price['rentPrice'])}"
    return deposit


def price_changed(article: Dict) -> bool:
    """가격 변동 여부(-1 인하, 1 인상).

    '가격인하' 태그는 예전부터 인상도 포함했다. 과거 통계와 이어지도록 같은 기준을 쓴다.
    """
    return bool((article.get("priceInfo") or {}).get("priceChangeStatus"))


def age_tag(years) -> Optional[str]:
    if years is None:
        return None
    return next((tag for limit, tag in _AGE_TAGS if years <= limit), "25년이상")


def build_tags(article: Dict) -> List[str]:
    """새 API는 태그를 주지 않으므로 응답 값으로 알 수 있는 것만 만든다. 토지는 건물 태그가 없다."""
    tags = ["급매"]
    if article.get("realEstateType") != "E03":
        age = age_tag((article.get("buildingInfo") or {}).get("approvalElapsedYear"))
        if age:
            tags.append(age)
        description = description_of(article)
        tags += [word for word in _TEXT_TAGS if word in description]
    if price_changed(article):
        tags.append(PRICE_CHANGE_TAG)
    return tags


def area_m2(article: Dict) -> Optional[float]:
    """예전 값과 같은 기준: 분양권은 계약면적, 나머지는 대지면적(소수점 버림)."""
    space = article.get("spaceInfo") or {}
    key = "contractSpace" if article.get("realEstateType") == "B02" else "landSpace"
    return float(int(space.get(key) or 0)) or None


def floor_text(article: Dict) -> str:
    """토지는 빈 값, 상가주택은 건물의 '지상/지하' 층수, 분양권은 '해당층/전체층'."""
    detail = article.get("articleDetail") or {}
    kind = article.get("realEstateType")
    if kind == "E03":
        return ""
    if kind == "D05":
        floors = detail.get("floorDetailInfo") or {}
        return f"{floors.get('groundTotalFloor') or '-'}/{floors.get('undergroundTotalFloor') or '-'}"
    return detail.get("floorInfo") or ""


def article_url(article_no) -> str:
    return f"https://fin.land.naver.com/articles/{article_no}"


def to_listing(article: Dict, region: str, district: str, center: Dict) -> Dict:
    """새로 찾은 매물을 DB 저장용 dict로 바꾼다. 좌표가 없으면 구 중심을 쓴다."""
    number = str(article["articleNumber"])
    spot = (article.get("address") or {}).get("coordinates") or {}
    return {
        "article_no": number,
        "region": region,
        "district": district,
        "property_type": PROPERTY_TYPES.get(article.get("realEstateType"), article.get("realEstateType")),
        "raw_property_code": RAW_CODES.get(article.get("realEstateType")),
        "trade_type": TRADE_TYPES.get(article.get("tradeType"), article.get("tradeType")),
        "price": format_price(article),
        "area": (article.get("spaceInfo") or {}).get("supplySpaceName") or "",
        "area_m2": area_m2(article),
        "floor": floor_text(article),
        "building_name": article.get("articleName") or "",
        "description": description_of(article),
        "is_urgent": True,
        "tags": build_tags(article),
        "confirmed_date": confirmed_on(article).replace("-", ""),
        "latitude": spot.get("yCoordinate") or center["lat"],
        "longitude": spot.get("xCoordinate") or center["lng"],
        "naver_url": article_url(number),
    }


def refresh_listing(row: Dict, article: Dict) -> Dict:
    """이미 저장된 급매에 현재 가격·설명을 반영한다. 지역·유형·기존 태그는 유지한다."""
    tags = [tag for tag in row.get("tags") or [] if tag != PRICE_CHANGE_TAG]
    if price_changed(article):
        tags.append(PRICE_CHANGE_TAG)
    return {
        **row,
        "price": format_price(article) or row.get("price"),
        "description": description_of(article),
        "confirmed_date": confirmed_on(article).replace("-", "") or row.get("confirmed_date"),
        "tags": tags,
        "naver_url": article_url(row["article_no"]),
    }
