"""speech_controller.py -- 顺序发言控制器

职责（对应 V8.1 §3.1.2 ④⑤⑥）：
  - 按座位号顺序轮转发言（每轮起始座位轮转，由 game.speech_order_for_round() 给出）
  - 向当前发言玩家单播 request_action(speech)，向其他人广播 turn_change
  - 字数校验（10~40）与动态敏感词校验（命中玩家自己的词 -> WORD_REVEALED，要求重写）
  - 超时弃权兜底：超时记 status=TIMEOUT 并推进指针（AI 与人类同罚）
  - 本轮所有存活玩家发言完毕后，通过 on_complete 回调触发投票阶段

线程模型：单事件循环，用 asyncio.Lock 串行化"结算当前发言座"逻辑，避免超时任务与
提交回包并发推进指针。on_complete 通过 create_task 在锁外执行，防止回调反向获取锁死锁。
"""
from __future__ import annotations

import asyncio
import logging

from utils import now_ms

logger = logging.getLogger("undercover.speech")


class SpeechController:
    def __init__(self, game, manager, on_complete):
        """
        :param game: UndercoverGame 实例（duck-typed），需提供：
            game_id, round, config(speech_time_limit_sec/speech_min_chars/speech_max_chars),
            speech_order_for_round() -> list[int], player_by_seat(seat) -> Player(name, assigned_word, stats),
            record_speech(seat, content, status, index)
        :param manager: ConnectionManager，需提供 send_to_seat / send_to_others / broadcast
        :param on_complete: async 回调，本轮发言结束时调用（无参），通常用于启动投票
        """
        self.game = game
        self.manager = manager
        self.on_complete = on_complete
        self.order: list[int] = []
        self.idx: int = 0
        self.index_in_round: int = 0          # 本轮第几条发言（1 起）
        self.current_deadline: int | None = None   # 当前发言座的截止时间（供重连快照用）
        self._timer: asyncio.Task | None = None
        self._done: bool = False
        self._lock = asyncio.Lock()

    @property
    def current_seat(self) -> int | None:
        if self._done or not self.order or self.idx >= len(self.order):
            return None
        return self.order[self.idx]

    async def start_round(self):
        self.order = self.game.speech_order_for_round()
        self.idx = 0
        self.index_in_round = 0
        self._done = False
        await self.manager.broadcast(self.game.game_id, {
            "type": "round_start",
            "round": self.game.round,
            "phase": "speech",
            "speech_order": list(self.order),
            "start_seat": self.order[0] if self.order else None,
        })
        if self.order:
            await self._prompt_current()
        else:
            # 无存活玩家（极端情况），直接结束
            asyncio.create_task(self._safe_complete())

    async def _prompt_current(self):
        seat = self.order[self.idx]
        player = self.game.player_by_seat(seat)
        duration_ms = self.game.config.speech_time_limit_sec * 1000
        deadline = now_ms() + duration_ms
        self.index_in_round = self.idx + 1
        self.current_deadline = deadline
        await self.manager.send_to_seat(self.game.game_id, seat, {
            "type": "request_action",
            "action_type": "speech",
            "current_seat": seat,
            "deadline_ts": deadline,
            "duration_ms": duration_ms,
            "round": self.game.round,
            "speech_index": self.index_in_round,
        })
        await self.manager.send_to_others(self.game.game_id, seat, {
            "type": "turn_change",
            "current_seat": seat,
            "speaker_name": player.name,
            "deadline_ts": deadline,
            "duration_ms": duration_ms,
            "round": self.game.round,
            "speech_index": self.index_in_round,
        })
        self._timer = asyncio.create_task(self._timeout(seat, deadline))

    async def _timeout(self, seat: int, deadline: int):
        try:
            await asyncio.sleep(max(0.0, (deadline - now_ms()) / 1000.0))
        except asyncio.CancelledError:
            return
        async with self._lock:
            if self._done or self.current_seat != seat:
                return  # 已被合法发言推进，或本轮已结束
            self._timer = None
            player = self.game.player_by_seat(seat)
            self.game.record_speech(seat, "", "TIMEOUT", self.index_in_round)
            player.stats["speech_timeouts"] += 1
            logger.info("[game=%s round=%d] seat %d speech TIMEOUT", self.game.game_id, self.game.round, seat)
            await self.manager.broadcast(self.game.game_id, {
                "type": "speech_broadcast",
                "seat": seat,
                "name": player.name,
                "content": "",
                "status": "TIMEOUT",
                "round": self.game.round,
                "index": self.index_in_round,
            })
            await self._advance_locked()

    async def on_speech(self, seat: int, content: str) -> bool:
        """处理玩家提交的发言。
        :return: True=已被消费（含校验失败要求重写）；False=无效（非当前发言座或本轮已结束）
        """
        async with self._lock:
            if self._done:
                return False
            if seat != self.current_seat:
                return False
            cfg = self.game.config
            content = (content or "").strip()
            # 字数校验（服务端强校验，前端 disable 只是体验）
            if len(content) < cfg.speech_min_chars:
                await self.manager.send_to_seat(self.game.game_id, seat, {
                    "type": "speech_rejected", "reason": "TOO_SHORT",
                    "message": f"发言至少 {cfg.speech_min_chars} 字"})
                return True
            if len(content) > cfg.speech_max_chars:
                await self.manager.send_to_seat(self.game.game_id, seat, {
                    "type": "speech_rejected", "reason": "TOO_LONG",
                    "message": f"发言最多 {cfg.speech_max_chars} 字"})
                return True
            # 动态敏感词：命中玩家自己的词 -> 拦截，保持发言权，等待重写（占用剩余时间）
            player = self.game.player_by_seat(seat)
            if self._contains_own_word(content, player.assigned_word):
                await self.manager.send_to_seat(self.game.game_id, seat, {
                    "type": "speech_rejected", "reason": "WORD_REVEALED",
                    "message": "发言包含敏感词，请换个说法"})
                return True
            # 通过：取消超时计时器，记录并广播
            if self._timer and not self._timer.done():
                self._timer.cancel()
            self._timer = None
            self.game.record_speech(seat, content, "OK", self.index_in_round)
            player.stats["speeches_made"] += 1
            await self.manager.broadcast(self.game.game_id, {
                "type": "speech_broadcast",
                "seat": seat,
                "name": player.name,
                "content": content,
                "status": "OK",
                "round": self.game.round,
                "index": self.index_in_round,
            })
            await self._advance_locked()
            return True

    async def _advance_locked(self):
        """调用前需已持有 self._lock。"""
        self.idx += 1
        if self.idx >= len(self.order):
            self._done = True
            asyncio.create_task(self._safe_complete())   # 锁外执行回调
        else:
            await self._prompt_current()

    async def _safe_complete(self):
        try:
            if self.on_complete:
                await self.on_complete()
        except Exception:
            logger.exception("speech on_complete callback failed")

    async def cancel(self):
        if self._timer and not self._timer.done():
            self._timer.cancel()
            try:
                await self._timer
            except (asyncio.CancelledError, Exception):
                pass
        self._done = True

    @staticmethod
    def _contains_own_word(content: str, assigned_word: str) -> bool:
        """动态敏感词主判定：发言是否包含玩家自己的完整词。
        辅助 char 级拦截可在词库 self_filter_chars 基础上扩展（本期按 V8.0 用完整词判定）。

        策略：简单子串匹配，因为：
        1. 多字词：直接匹配即可
        2. 单字词：很难精确界定词边界，简单匹配已足够作为提示
        3. 用户如果真的想隐藏单字词，自然会完全避免使用该字
        """
        if not assigned_word:
            return False
        return assigned_word in content
