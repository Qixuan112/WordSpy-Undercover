"""main.py -- 词语卧底 AI 玩家插件主类

对应 V8.1 §3.2 的 undercover_plugin（V8.0 中的 kira_plugin_main.py）。
继承 KiraAI BasePlugin，在 initialize() 中后台启动 WebSocket 客户端连接游戏服务器，
以平等平级玩家身份参与发言与投票；LLM 调用经 KiraAI 核心引擎，超时降级以保证不弃权。

关键修正（V8.1 §0）：生命周期钩子是 initialize()/terminate()，不是 on_load；
WS 长连接必须 asyncio.create_task 后台启动，否则会卡死框架启动。
"""
from __future__ import annotations

import asyncio
import logging
import os
import random
import re
import sys

# 确保插件目录在 sys.path 上，无论框架以包还是模块方式加载本文件都能导入同目录模块
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from core.plugin import BasePlugin                       # noqa: E402
from core.provider import LLMRequest                     # noqa: E402
from core.prompt_manager import Prompt                   # noqa: E402

from ws_client import GameWSClient                       # noqa: E402
from prompts import build_speech_prompt, build_vote_prompt  # noqa: E402

logger = logging.getLogger("undercover.plugin")

# 降级发言池（LLM 超时/失败时随机选用，避免每次相同暴露 AI 身份）
FALLBACK_SPEECHES = [
    "这个东西我平时挺常见的，说起来还挺有意思。",
    "让我想想，这玩意儿确实有点特别，不太好形容。",
    "感觉日常里偶尔会碰到，不算太陌生吧。",
    "嗯，这个东西我还算熟悉，一时不知从哪说起。",
    "说起来它挺有特点的，大家应该都见过。",
]


class UndercoverPlugin(BasePlugin):
    def __init__(self, ctx, cfg: dict):
        super().__init__(ctx, cfg)
        self.server_url: str = self.plugin_cfg.get("server_url", "ws://127.0.0.1:18000/ws")
        self.access_token: str = self.plugin_cfg.get("access_token", "") or ""
        self.player_name: str = self.plugin_cfg.get("player_name", "Kira")
        self.speech_min: int = int(self.plugin_cfg.get("speech_min_length", 10))
        self.speech_max: int = int(self.plugin_cfg.get("speech_max_length", 40))
        self.llm_timeout: float = float(self.plugin_cfg.get("llm_timeout", 40))
        self.reconnect_interval: float = float(self.plugin_cfg.get("reconnect_interval", 5))
        self.model_uuid = self.plugin_cfg.get("model_uuid") or None
        self.persona_civ: str = self.plugin_cfg.get("persona_civilian", "")
        self.persona_uc: str = self.plugin_cfg.get("persona_undercover", "")

        # 游戏私有状态（仅自己的信息 + 公开历史）
        self.my_word: str | None = None
        self.my_identity: str | None = None
        self.my_seat: int | None = None
        self.seats: list[dict] = []
        self.speech_history: list[dict] = []
        self.round: int = 0
        self.game_id: str | None = None
        self._speech_retries: int = 0

        self._client: GameWSClient | None = None
        self._task: asyncio.Task | None = None

    # ---------------- 生命周期 ----------------
    async def initialize(self):
        logger.info("[Undercover] initialize -> %s as '%s'", self.server_url, self.player_name)
        self._client = GameWSClient(
            server_url=self.server_url,
            access_token=self.access_token,
            player_name=self.player_name,
            on_message=self._on_message,
            reconnect_interval=self.reconnect_interval,
        )
        # 后台跑长连接，initialize 立即返回（否则会卡死框架启动）
        self._task = asyncio.create_task(self._client.run())

    async def terminate(self):
        logger.info("[Undercover] terminate")
        if self._client:
            await self._client.close()
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass

    # ---------------- 消息分发 ----------------
    async def _on_message(self, msg: dict):
        t = msg.get("type")
        if t == "match_success":
            self.game_id = msg.get("game_id")
            self.my_seat = msg.get("your_seat")
            self.seats = msg.get("seats", [])
            self.speech_history = []
            self.round = 0
            logger.info("[Undercover] matched game=%s seat=%d", self.game_id, self.my_seat)
        elif t == "deal_card":
            self.my_word = msg.get("word")
            self.my_identity = msg.get("identity")  # AI 座位会下发 identity；人类不下发
            logger.info("[Undercover] dealt word identity=%s", self.my_identity)
        elif t == "round_start":
            self.round = msg.get("round", self.round)
        elif t == "speech_broadcast":
            self.speech_history.append({
                "round": msg.get("round"), "seat": msg.get("seat"),
                "content": msg.get("content"), "status": msg.get("status", "OK")})
        elif t == "vote_result":
            eliminated = msg.get("eliminated_seat")
            if eliminated is not None:
                for s in self.seats:
                    if s.get("seat") == eliminated:
                        s["alive"] = False
            self.round = msg.get("round", self.round)
        elif t == "game_over":
            logger.info("[Undercover] game over winner=%s", msg.get("winner"))
            self._reset_state()
        elif t == "request_action":
            if msg.get("action_type") == "speech":
                self._speech_retries = 0
            await self._handle_request(msg)
        elif t == "speech_rejected":
            await self._on_speech_rejected(msg)
        elif t == "error":
            # Handle generic errors from server
            logger.warning("[Undercover] server error: %s", msg.get("message", "unknown"))
        # 其余消息（turn_change / phase_change / vote_cast_update / vote_ack / pong）忽略或仅记录

    # ---------------- 请求处理 ----------------
    async def _handle_request(self, msg: dict):
        action = msg.get("action_type")
        try:
            if action == "speech":
                content = await self._gen_speech(avoid_strict=False)
                await self._client.send({"type": "submit_speech", "content": content})
            elif action == "vote":
                target = await self._gen_vote(msg)
                await self._client.send({"type": "submit_vote", "target_seat": target})
        except Exception:
            logger.exception("[Undercover] handle %s failed", action)
            await self._fallback(action, msg)

    async def _on_speech_rejected(self, msg: dict):
        if msg.get("reason") != "WORD_REVEALED":
            return
        if self._speech_retries > 1:
            logger.warning("[Undercover] speech rejected twice, give up (server will timeout)")
            return
        self._speech_retries += 1
        logger.info("[Undercover] speech rejected (WORD_REVEALED), retry %d", self._speech_retries)
        content = await self._gen_speech(avoid_strict=True)
        await self._client.send({"type": "submit_speech", "content": content})

    async def _fallback(self, action: str, msg: dict):
        if action == "speech":
            await self._client.send({"type": "submit_speech",
                                     "content": self._select_safe_fallback()})
        elif action == "vote":
            cands = [c["seat"] for c in msg.get("candidates", []) if c.get("seat") != self.my_seat]
            target = random.choice(cands) if cands else None
            await self._client.send({"type": "submit_vote", "target_seat": target})

    # ---------------- 发言生成 ----------------
    async def _gen_speech(self, avoid_strict: bool = False) -> str:
        persona = self.persona_uc if self.my_identity == "UNDERCOVER" else self.persona_civ
        sys_p = build_speech_prompt(
            persona, self.my_identity, self.my_word, self.my_seat, self.seats,
            self.speech_history, self.round, self.speech_min, self.speech_max,
            avoid_strict=avoid_strict)
        text = self._clean(await self._call_llm(sys_p))
        if not text or len(text) < self.speech_min:
            text = self._select_safe_fallback()   # 降级短句（随机，避免重复暴露）
        return text[:self.speech_max]

    def _select_safe_fallback(self) -> str:
        """Select a fallback speech that doesn't contain the player's own word."""
        if not self.my_word:
            return random.choice(FALLBACK_SPEECHES)

        # Filter fallbacks that don't contain the word
        safe_fallbacks = [fb for fb in FALLBACK_SPEECHES if self.my_word not in fb]

        if safe_fallbacks:
            return random.choice(safe_fallbacks)
        else:
            # If all fallbacks contain the word (unlikely), generate a generic one
            return "这个话题确实挺有意思的，让我再想想。"

    async def _gen_vote(self, msg: dict) -> int | None:
        candidates = msg.get("candidates", [])
        cand_seats = [c["seat"] for c in candidates]
        cand_names = {c["seat"]: c.get("name", "?") for c in candidates}
        sys_p = build_vote_prompt(
            self.my_identity, self.my_word, self.my_seat, self.seats,
            self.speech_history, cand_seats, cand_names, self.round)
        text = (await self._call_llm(sys_p)) or ""
        target = self._parse_seat(text, cand_seats)
        if target is None:
            pool = [s for s in cand_seats if s != self.my_seat]
            target = random.choice(pool) if pool else (cand_seats[0] if cand_seats else None)
        return target

    # ---------------- LLM 调用 ----------------
    async def _call_llm(self, system_prompt: str) -> str | None:
        if not system_prompt:
            return None
        client = self._get_client()
        if client is None:
            logger.warning("[Undercover] no LLM client available")
            return None
        llm_req = LLMRequest(system_prompt=[Prompt(system_prompt)], user_prompt=[])
        llm_req.assemble_prompt()
        try:
            resp = await asyncio.wait_for(client.chat(llm_req), timeout=self.llm_timeout)
            return resp.text_response
        except asyncio.TimeoutError:
            logger.warning("[Undercover] LLM timeout (%ss)", self.llm_timeout)
            return None
        except Exception as e:
            logger.error("[Undercover] LLM error: %s", e)
            return None

    def _get_client(self):
        if self.model_uuid:
            try:
                c = self.ctx.get_llm_client(model_uuid=self.model_uuid)
                if c:
                    return c
            except Exception:
                pass
        try:
            return self.ctx.get_default_fast_llm_client()
        except Exception:
            pass
        try:
            return self.ctx.get_default_llm_client()
        except Exception:
            return None

    # ---------------- 辅助 ----------------
    @staticmethod
    def _clean(text: str | None) -> str:
        if not text:
            return ""
        text = text.strip().replace("\n", " ").replace("\r", " ")
        for q in ['"', "'", "「", "」", "“", "”", "《", "》", "（", "）", "(", ")"]:
            text = text.replace(q, "")
        return text.strip()

    def _parse_seat(self, text: str, cand_seats: list[int]) -> int | None:
        for tok in re.findall(r"\d+", text or ""):
            v = int(tok)
            if v in cand_seats:
                return v
        for s in cand_seats:
            name = next((c.get("name") for c in self.seats if c.get("seat") == s), None)
            if name and name in (text or ""):
                return s
        return None

    def _reset_state(self):
        self.my_word = None
        self.my_identity = None
        self.my_seat = None
        self.seats = []
        self.speech_history = []
        self.round = 0
        self.game_id = None
        self._speech_retries = 0
