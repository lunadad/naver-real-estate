"""크롤 세션 조회 공용 헬퍼 — 최신 세션과 "7일 전" 비교 세션 고르기.

7일 전 세션은 라이브 성공 세션 중 최신 세션 시각 -7일에 가장 가까운 것을 쓴다. 그날 크롤링이
빠졌으면 하루 앞뒤(±36시간)까지 허용하고, 화면에 비교한 날짜를 함께 보여준다. 그 안에도
없으면 None (거짓 비교를 만들지 않는다).
"""

from datetime import datetime, timedelta, timezone
from typing import Optional, Sequence, Tuple

WEEK_WINDOW = timedelta(hours=36)
KST_OFFSET = timedelta(hours=9)
# 2026-12-24까지의 크롤러는 구·유형·거래마다 400건까지만 읽었다. 아래 지역은 아파트 매매가 그 상한에
# 걸려 있었고 2026-12-31에 전체를 다시 채웠으므로, 그날까지의 기록과 비교하면 가짜 급증이 된다.
COVERAGE_CHANGED_ON = "2026-12-31"
COVERAGE_CHANGED_DISTRICTS = {
    ("서울특별시", "서초구"), ("서울특별시", "강남구"), ("서울특별시", "송파구"), ("서울특별시", "강동구"),
    ("경기도", "평택시"), ("경기도", "고양시"), ("경기도", "시흥시"), ("경기도", "김포시"), ("경기도", "양주시"),
    ("부산광역시", "해운대구"), ("부산광역시", "수영구"), ("부산광역시", "동래구"), ("부산광역시", "남구"),
    ("대구광역시", "달서구"), ("세종특별자치시", "세종특별자치시"), ("경상남도", "김해시"),
}
LIVE_SESSION_SQL = "status = 'success' AND COALESCE(source, 'naver') <> 'demo'"


def coverage_changed(region: str, district: str, compared_to: Optional[dict]) -> bool:
    """비교 기준일이 수집 범위가 넓어지기 전이라 주간 비교를 비워 둬야 하는 지역인가."""
    return bool(
        compared_to
        and compared_to["date"] <= COVERAGE_CHANGED_ON
        and (region, district) in COVERAGE_CHANGED_DISTRICTS
    )


def parse_dt(value) -> Optional[datetime]:
    """ISO 문자열/datetime → naive datetime (tz가 있으면 UTC 기준으로 정규화)."""
    if value is None:
        return None
    if not isinstance(value, datetime):
        try:
            value = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def pick_week_ago_session(
    sessions: Sequence[Tuple[str, object]], latest_session_id: str, latest_at
) -> Optional[str]:
    """(session_id, crawled_at) 목록에서 latest -7일 ±36h에 가장 가까운 세션 id."""
    latest_dt = parse_dt(latest_at)
    if latest_dt is None:
        return None
    target = latest_dt - timedelta(days=7)
    best_id, best_gap = None, None
    for session_id, crawled_at in sessions:
        if session_id == latest_session_id:
            continue
        dt = parse_dt(crawled_at)
        if dt is None:
            continue
        gap = abs(dt - target)
        if gap <= WEEK_WINDOW and (best_gap is None or gap < best_gap):
            best_id, best_gap = session_id, gap
    return best_id


def get_latest_session(db, conn) -> Tuple[Optional[str], Optional[datetime]]:
    """사이트가 보여주는 최신 세션(listings 기준)과 그 크롤 시각."""
    session_id = db._get_latest_visible_session_id(conn)
    if not session_id:
        return None, None
    row = conn.execute(
        "SELECT crawled_at FROM crawl_history WHERE session_id = ? ORDER BY crawled_at DESC LIMIT 1",
        (session_id,),
    ).fetchone()
    crawled_at = row["crawled_at"] if row else None
    if crawled_at is None:
        row = conn.execute(
            "SELECT MAX(crawled_at) AS crawled_at FROM listings WHERE crawl_session = ?",
            (session_id,),
        ).fetchone()
        crawled_at = row["crawled_at"] if row else None
    return session_id, parse_dt(crawled_at)


def get_week_ago_session(conn, latest_session_id: str, latest_at) -> Tuple[Optional[str], Optional[dict]]:
    """비교할 세션 id와 화면에 보여줄 비교 기준 {"date": KST 날짜, "days": 며칠 전}."""
    rows = conn.execute(
        f"SELECT session_id, crawled_at FROM crawl_history WHERE {LIVE_SESSION_SQL} "
        "ORDER BY crawled_at DESC LIMIT 500"
    ).fetchall()
    sessions = [(row["session_id"], row["crawled_at"]) for row in rows]
    session_id = pick_week_ago_session(sessions, latest_session_id, latest_at)
    if session_id is None:
        return None, None
    compared = (parse_dt(dict(sessions)[session_id]) + KST_OFFSET).date()
    latest = (parse_dt(latest_at) + KST_OFFSET).date()
    return session_id, {"date": compared.isoformat(), "days": (latest - compared).days}
