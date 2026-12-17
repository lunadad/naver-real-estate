"""그날(KST) 크롤링이 성공했는지 공개 API로 확인하고, 없으면 텔레그램으로 알린다.

맥미니 밖(GitHub Actions)에서 돌린다 — 맥이 꺼지거나 재부팅돼 크롤 프로세스가
아예 뜨지 않으면 크롤러 자신의 실패 알림도 나가지 않기 때문이다.
표준 라이브러리만 쓴다 (Actions에서 의존성 설치 없이 실행).
"""

import json
import os
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
SITES = [
    ("주거용", "https://naver-real-estate-henna.vercel.app"),
    ("상업용", "https://naver-real-estate-v2.vercel.app"),
]
# 마지막 크롤 슬롯(상업 16시)이 끝났다고 보는 시각. 이보다 이르면 전날을 검사한다.
# GitHub 예약 실행은 몇 시간씩 밀려 KST 자정을 넘기기도 한다 (12/17·12/18 새벽 오탐).
DAY_DONE_HOUR = 17


def target_day(now):
    """검사할 KST 날짜: 그날 슬롯이 다 끝났으면 오늘, 아니면 어제."""
    local = now.astimezone(KST)
    if local.hour >= DAY_DONE_HOUR:
        return local.date()
    return local.date() - timedelta(days=1)


def crawled_today(status, today):
    """crawl-status 응답의 마지막 성공 크롤이 today(KST 날짜)인지."""
    last = (status or {}).get("last_crawl") or {}
    raw = last.get("crawled_at")
    if not raw or last.get("status") not in (None, "success"):
        return False
    try:
        crawled = datetime.fromisoformat(raw)
    except ValueError:
        return False
    if crawled.tzinfo is None:
        crawled = crawled.replace(tzinfo=KST)
    return crawled.astimezone(KST).date() == today


def describe_last(status):
    raw = ((status or {}).get("last_crawl") or {}).get("crawled_at")
    if not raw:
        return "기록 없음"
    try:
        return datetime.fromisoformat(raw).astimezone(KST).strftime("%m/%d %H:%M")
    except ValueError:
        return raw


def fetch_status(base_url, timeout=30):
    with urllib.request.urlopen(f"{base_url}/api/crawl-status", timeout=timeout) as res:
        return json.load(res)


def build_problems(sites, today, fetch=fetch_status):
    problems = []
    for name, url in sites:
        try:
            status = fetch(url)
        except Exception as exc:  # noqa: BLE001 — 사이트 장애도 알릴 대상
            problems.append(f"• {name}: 상태 API 응답 없음 ({type(exc).__name__})")
            continue
        if not crawled_today(status, today):
            problems.append(f"• {name}: 오늘 크롤링 없음 (마지막 성공 {describe_last(status)})")
    return problems


def send_telegram(token, chat_id, text):
    data = urllib.parse.urlencode({"chat_id": chat_id, "text": text}).encode()
    req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=data)
    with urllib.request.urlopen(req, timeout=30) as res:
        res.read()


def main():
    today = target_day(datetime.now(KST))
    problems = build_problems(SITES, today)
    if not problems:
        print(f"{today}: 두 크롤링 모두 정상")
        return 0
    text = "⚠️ 크롤링 감시 ({})\n{}\n\n맥미니 전원·로그인 상태를 확인하세요.".format(
        today.strftime("%m/%d"), "\n".join(problems)
    )
    print(text)
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID 없음 — 알림 생략", file=sys.stderr)
        return 1
    send_telegram(token, chat_id, text)
    return 1


if __name__ == "__main__":
    sys.exit(main())
