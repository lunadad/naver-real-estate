"""Hermes 플러그인: 부동산 급매 알리미 텔레그램 명령과 자유 질문용 도구.

~/.hermes/plugins/real-estate 로 이 폴더를 심볼릭 링크해 설치한다. 실제 처리는 저장소의
telegram_commands.py(명령)·telegram_tools.py(도구)가 하며, 이 파일은 등록과 예외 차단만 맡는다.
"""

import asyncio
import json
import logging
import sys
from pathlib import Path

logger = logging.getLogger(__name__)

# integrations/hermes/real-estate → 저장소 루트 (심볼릭 링크를 따라간다)
REPO_ROOT = Path(__file__).resolve().parents[3]
# 맨 뒤에 붙인다: 앞에 두면 저장소의 database.py·notifier.py 같은 모듈이 Hermes 자신의
# 같은 이름 모듈을 가릴 수 있다.
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

ERROR_REPLY = "명령 처리 중 오류가 났습니다. 잠시 후 다시 시도해 주세요."


def _wrap(handler_name: str):
    async def handler(raw_args: str = ""):
        try:
            import telegram_commands

            return await asyncio.to_thread(getattr(telegram_commands, handler_name), raw_args or "")
        except Exception:
            logger.exception("real-estate /%s 처리 실패", handler_name)
            return ERROR_REPLY

    return handler


def _tool_handler(spec_name: str):
    def handler(args, **_kwargs):
        try:
            import telegram_tools

            spec = next(s for s in telegram_tools.TOOL_SPECS if s["name"] == spec_name)
            result = spec["handler"](dict(args or {}))
        except Exception:
            logger.exception("real-estate 도구 %s 실패", spec_name)
            result = {"error": ERROR_REPLY}
        return json.dumps(result, ensure_ascii=False, default=str)

    return handler


def _register_tools(ctx):
    """자유 질문용 도구: Hermes 에이전트가 텔레그램 질문에 답할 때 호출한다."""
    import telegram_tools

    for spec in telegram_tools.TOOL_SPECS:
        ctx.register_tool(
            name=spec["name"], toolset="real-estate", handler=_tool_handler(spec["name"]),
            description=spec["description"], emoji="\U0001f3e0",
            schema={"name": spec["name"], "description": spec["description"], "parameters": spec["parameters"]},
            default_platforms=("telegram", "cli"),
        )


def register(ctx):
    try:
        _register_tools(ctx)
    except Exception:
        logger.exception("real-estate 도구 등록 실패 (명령은 계속 등록)")
    ctx.register_command(
        "deals", _wrap("handle_deals"),
        description="진짜 급매 찾기: /deals 송파 20억 15%",
        args_hint="<지역> [가격상한] [최소할인%]",
    )
    ctx.register_command(
        "complex", _wrap("handle_complex"),
        description="단지 급매 요약: /complex 헬리오시티",
        args_hint="<단지명> [구]",
    )
    ctx.register_command(
        "weekly", _wrap("handle_weekly"),
        description="주간 급매 리포트 지금 받기",
    )
    ctx.register_command(
        "dealalert", _wrap("handle_dealalert"),
        description="진짜 급매 텔레그램 알림: add/list/del",
        args_hint="add <지역> [가격상한] [할인%] | list | del <번호>",
    )
