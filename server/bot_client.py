"""bot_client.py -- 独立 LLM 驱动的 AI 玩家客户端（测试/多实例用）

复用 KiraAI 插件的 prompts.py（单一真相源），但 LLM 调用走 AsyncOpenAI 直连，
不依赖 KiraAI 框架。用于：
  1. 真实验证"AI 玩家 <-> 服务器"全链路（含 LLM 延迟、身份下发、speech_rejected 重试、超时）
  2. README 引用的 AI 多实例启动方式

环境变量：
  LLM_API_KEY, LLM_BASE_URL, LLM_MODEL   LLM 凭据
  SERVER_URL=ws://127.0.0.1:18000/ws      游戏服务器
  BOT_COUNT=4                              bot 数量
  SPEECH_LLM_TIMEOUT=55 / VOTE_LLM_TIMEOUT=45
  SPEECH_MIN=10 / SPEECH_MAX=40
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import re
import sys
import time

import websockets
from openai import AsyncOpenAI

# 复用插件 prompts（单一真相源）。支持两种布局：
#   1) 本仓库：  server/bot_client.py + kira_plugin/prompts.py   -> ../kira_plugin
#   2) 旧开发树： server/bot_client.py + KiraAI-main/data/plugins/undercover_plugin/prompts.py
_HERE = os.path.dirname(os.path.abspath(__file__))
for _candidate in (
    os.path.join(_HERE, "..", "kira_plugin"),
    os.path.join(_HERE, "..", "KiraAI-main", "data", "plugins", "undercover_plugin"),
):
    _candidate = os.path.abspath(_candidate)
    if os.path.isfile(os.path.join(_candidate, "prompts.py")):
        sys.path.insert(0, _candidate)
        break
from prompts import build_speech_prompt, build_vote_prompt  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("bot")

LLM_API_KEY = os.environ.get("LLM_API_KEY", "")
LLM_BASE_URL = os.environ.get("LLM_BASE_URL", "https://ark.cn-beijing.volces.com/api/coding/v1")
LLM_MODEL = os.environ.get("LLM_MODEL", "ark-code-latest")
SERVER_URL = os.environ.get("SERVER_URL", "ws://127.0.0.1:18000/ws")
BOT_COUNT = int(os.environ.get("BOT_COUNT", "4"))
SPEECH_LLM_TIMEOUT = float(os.environ.get("SPEECH_LLM_TIMEOUT", "55"))
VOTE_LLM_TIMEOUT = float(os.environ.get("VOTE_LLM_TIMEOUT", "45"))
SPEECH_MIN = int(os.environ.get("SPEECH_MIN", "10"))
SPEECH_MAX = int(os.environ.get("SPEECH_MAX", "40"))

FALLBACK_SPEECHES = [
    "这个东西我平时挺常见的，说起来还挺有意思。",
    "让我想想，这玩意儿确实有点特别，不太好形容。",
    "感觉日常里偶尔会碰到，不算太陌生吧。",
    "嗯，这个东西我还算熟悉，一时不知从哪说起。",
    "说起来它挺有特点的，大家应该都见过。",
]

_client: AsyncOpenAI | None = None


def llm_client() -> AsyncOpenAI:
    global _client
    if _client is None:
        _client = AsyncOpenAI(api_key=LLM_API_KEY, base_url=LLM_BASE_URL)
    return _client


class Bot:
    def __init__(self, idx: int):
        self.idx = idx
        self.name = f"Kira-{idx}"
        self.my_word = None
        self.my_identity = None
        self.my_seat = None
        self.seats: list[dict] = []
        self.history: list[dict] = []
        self.round = 0
        self.speech_retries = 0
        self.done = asyncio.Event()
        self.transcript: list[str] = []
        self.llm_latencies: list[float] = []

    async def run(self):
        try:
            async with websockets.connect(SERVER_URL, ping_interval=20, ping_timeout=20) as ws:
                await ws.send(json.dumps({"type": "join_match", "player_name": self.name,
                                          "client_role": "ai", "token": None}, ensure_ascii=False))
                async for raw in ws:
                    if self.done.is_set():
                        break
                    try:
                        msg = json.loads(raw)
                    except json.JSONDecodeError:
                        continue
                    await self._on_message(msg, ws)
        except Exception:
            logger.exception("bot %s crashed", self.name)

    async def _on_message(self, msg: dict, ws):
        t = msg.get("type")
        if t == "match_success":
            self.my_seat = msg.get("your_seat")
            self.seats = msg.get("seats", [])
            self.transcript.append(f"[{self.name}] matched seat={self.my_seat}")
        elif t == "deal_card":
            self.my_word = msg.get("word")
            self.my_identity = msg.get("identity")  # ai 座位应收到
            if self.my_identity is None:
                logger.warning("AI bot did not receive identity (word=%s); proceeding without persona", self.my_word)
            self.transcript.append(f"[{self.name}] dealt word={self.my_word} identity={self.my_identity}")
        elif t == "round_start":
            self.round = msg.get("round", self.round)
            self.transcript.append(f"[{self.name}] round {self.round} start")
        elif t == "speech_broadcast":
            self.history.append({"round": msg.get("round"), "seat": msg.get("seat"),
                                 "content": msg.get("content"), "status": msg.get("status", "OK")})
        elif t == "vote_result":
            eliminated = msg.get("eliminated_seat")
            if eliminated is not None:
                for s in self.seats:
                    if s.get("seat") == eliminated:
                        s["alive"] = False
            self.transcript.append(f"[{self.name}] vote_result: eliminated={eliminated} "
                                   f"uc={msg.get('eliminated_is_undercover')} tie={msg.get('is_tie')} next={msg.get('next_phase')}")
        elif t == "game_over":
            self.transcript.append(f"[{self.name}] GAME OVER winner={msg.get('winner')}")
            self.done.set()
        elif t == "request_action":
            await self._handle_request(msg, ws)
        elif t == "speech_rejected":
            await self._on_rejected(msg, ws)
        elif t == "error":
            # Handle generic errors (e.g., speech submitted out of turn)
            self.transcript.append(f"[{self.name}] error: {msg.get('message', 'unknown')}")

    async def _handle_request(self, msg: dict, ws):
        action = msg.get("action_type")
        if action == "speech":
            self.speech_retries = 0
            content = await self._gen_speech(avoid_strict=False)
            await ws.send(json.dumps({"type": "submit_speech", "content": content}, ensure_ascii=False))
            self.transcript.append(f"[{self.name}] speech(round {self.round}): {content}")
        elif action == "vote":
            target = await self._gen_vote(msg)
            await ws.send(json.dumps({"type": "submit_vote", "target_seat": target}, ensure_ascii=False))
            self.transcript.append(f"[{self.name}] vote -> seat {target}")

    async def _on_rejected(self, msg: dict, ws):
        if msg.get("reason") != "WORD_REVEALED" or self.speech_retries > 1:
            self.transcript.append(f"[{self.name}] speech rejected ({msg.get('reason')}), giving up")
            return
        self.speech_retries += 1
        self.transcript.append(f"[{self.name}] speech rejected WORD_REVEALED, retry {self.speech_retries}")
        content = await self._gen_speech(avoid_strict=True)
        await ws.send(json.dumps({"type": "submit_speech", "content": content}, ensure_ascii=False))

    async def _gen_speech(self, avoid_strict: bool) -> str:
        persona = ("你是卧底，模仿平民语气模糊描述。" if self.my_identity == "UNDERCOVER"
                   else "你是平民，生活化描述便于同类相认。")
        sys_p = build_speech_prompt(persona, self.my_identity, self.my_word, self.my_seat,
                                    self.seats, self.history, self.round, SPEECH_MIN, SPEECH_MAX,
                                    avoid_strict=avoid_strict)
        text = self._clean(await self._call_llm(sys_p, SPEECH_LLM_TIMEOUT, max_tokens=120))
        if not text or len(text) < SPEECH_MIN:
            # Choose fallback that doesn't contain the player's word
            text = self._select_safe_fallback()
        return text[:SPEECH_MAX]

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
        sys_p = build_vote_prompt(self.my_identity, self.my_word, self.my_seat, self.seats,
                                  self.history, cand_seats, cand_names, self.round)
        text = (await self._call_llm(sys_p, VOTE_LLM_TIMEOUT, max_tokens=30)) or ""
        target = self._parse_seat(text, cand_seats)
        if target is None:
            pool = [s for s in cand_seats if s != self.my_seat]
            target = random.choice(pool) if pool else (cand_seats[0] if cand_seats else None)
            self.transcript.append(f"[{self.name}] vote parse failed ('{text.strip()[:30]}'), fallback -> {target}")
        return target

    async def _call_llm(self, system_prompt: str, timeout: float, max_tokens: int) -> str | None:
        t0 = time.time()
        try:
            resp = await asyncio.wait_for(
                llm_client().chat.completions.create(
                    model=LLM_MODEL,
                    messages=[{"role": "system", "content": system_prompt}, {"role": "user", "content": "请输出："}],
                    max_tokens=max_tokens, temperature=0.8),
                timeout=timeout)
            dt = time.time() - t0
            self.llm_latencies.append(dt)
            return resp.choices[0].message.content
        except asyncio.TimeoutError:
            self.transcript.append(f"[{self.name}] LLM TIMEOUT ({timeout}s)")
            return None
        except Exception as e:
            self.transcript.append(f"[{self.name}] LLM ERROR: {type(e).__name__}: {str(e)[:120]}")
            return None

    @staticmethod
    def _clean(text):
        if not text:
            return ""
        text = text.strip().replace("\n", " ").replace("\r", " ")
        for q in ['"', "'", "「", "」", "“", "”", "《", "》", "（", "）", "(", ")", ":", "："]:
            text = text.replace(q, "")
        # 去掉常见前缀
        for pre in ["发言", "回答", "答", "描述"]:
            if text.startswith(pre):
                text = text[len(pre):]
        return text.strip()

    def _parse_seat(self, text, cand_seats):
        for tok in re.findall(r"\d+", text or ""):
            v = int(tok)
            if v in cand_seats:
                return v
        for s in cand_seats:
            name = next((c.get("name") for c in self.seats if c.get("seat") == s), None)
            if name and name in (text or ""):
                return s
        return None


async def main():
    bots = [Bot(i) for i in range(BOT_COUNT)]
    tasks = [asyncio.create_task(b.run()) for b in bots]
    # 等所有 bot 结束，或总超时
    try:
        await asyncio.wait_for(asyncio.gather(*[b.done.wait() for b in bots]), timeout=300)
    except asyncio.TimeoutError:
        logger.warning("overall timeout, some bots did not finish")
    for t in tasks:
        t.cancel()
    # 打印 transcript
    print("\n================ TRANSCRIPT ================")
    for b in bots:
        print(f"\n----- {b.name} (seat={b.my_seat}, word={b.my_word}, identity={b.my_identity}) -----")
        for line in b.transcript:
            print(" " + line)
        if b.llm_latencies:
            print(f"  LLM calls={len(b.llm_latencies)} "
                  f"avg={sum(b.llm_latencies)/len(b.llm_latencies):.1f}s "
                  f"max={max(b.llm_latencies):.1f}s")
    finished = sum(1 for b in bots if b.done.is_set())
    print(f"\n=== bots finished: {finished}/{BOT_COUNT} ===")
    if finished == BOT_COUNT:
        print("REAL-LLM E2E PASSED [OK]")
    else:
        print("REAL-LLM E2E INCOMPLETE [CHECK]")


if __name__ == "__main__":
    asyncio.run(main())
