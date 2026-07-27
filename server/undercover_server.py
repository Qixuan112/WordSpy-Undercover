"""undercover_server.py -- 《词语卧底》顺序打字对战版 游戏服务器

架构（对应 V8.1 §3.1 / §3.4）：
  - FastAPI + 原生 WebSocket，WS 升级为业务主通道（发言/投票走 WS，服务端主动 request_action）
  - MatchMaker：匹配队列，满员自动开局；人类浏览器与 AI 插件同协议接入
  - ConnectionManager：按 game_id + seat 路由消息，支持单播 / 群播他人 / 广播
  - UndercoverGame：游戏状态机（发牌 / 顺序发言 / 投票 / 平局兜底 / 胜负判定）
  - GameOrchestrator：驱动 阶段流转 + 投票超时 + 二次投票 + 结算
  - SpeechController（speech_controller.py）：顺序发言轮转 + 动态敏感词 + 超时弃权

身份隔离（V8.1 §3.4.5）：
  - deal_card 仅下发本人 word；AI 座位额外下发 identity（供人格注入），人类座位不下发
  - state_sync 同样仅 AI 返回 your_identity；终局 game_over 才全量揭示 words/identities

运行：uvicorn undercover_server:app --host 0.0.0.0 --port 18000 --workers 1
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from speech_controller import SpeechController
from utils import now_ms
from security import (
    ConnectionTracker,
    RoomAccessTracker,
    MessageRateLimiter,
    SecureTokenManager,
    AntiCheatMonitor
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("undercover.server")


# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #
@dataclass
class GameConfig:
    min_players: int = 4
    max_players: int = 8
    target_players: int = 4          # 匹配满员阈值（自动开局）；可经 TARGET_PLAYERS 调到 6/8
    speech_time_limit_sec: int = 60
    vote_time_limit_sec: int = 50
    runoff_vote_time_limit_sec: int = 35
    speech_min_chars: int = 10
    speech_max_chars: int = 40
    ai_ratio_max: float = 0.5

    @classmethod
    def from_env(cls) -> "GameConfig":
        target = int(os.getenv("TARGET_PLAYERS", "4"))
        target = max(cls.min_players, min(cls.max_players, target))   # 钳制到 [4, 8]
        return cls(
            target_players=target,
            speech_time_limit_sec=int(os.getenv("SPEECH_TIME_LIMIT", "60")),
            vote_time_limit_sec=int(os.getenv("VOTE_TIME_LIMIT", "50")),
            speech_min_chars=int(os.getenv("SPEECH_MIN_CHARS", "10")),
            speech_max_chars=int(os.getenv("SPEECH_MAX_CHARS", "40")),
        )


# --------------------------------------------------------------------------- #
# 数据模型
# --------------------------------------------------------------------------- #
@dataclass
class Player:
    player_id: str
    seat: int
    name: str
    client_role: str                 # "human" | "ai"
    token: str
    identity: str | None = None      # "CIVILIAN" | "UNDERCOVER"
    assigned_word: str | None = None
    is_alive: bool = True
    is_host: bool = False
    ws: WebSocket | None = None
    stats: dict = field(default_factory=lambda: {
        "speeches_made": 0, "votes_cast": 0, "speech_timeouts": 0, "vote_timeouts": 0})


def gen_id(prefix: str = "") -> str:
    return prefix + secrets.token_hex(6)


def gen_token() -> str:
    return secrets.token_urlsafe(24)


# --------------------------------------------------------------------------- #
# 词库
# --------------------------------------------------------------------------- #
def load_word_pairs(path: Path) -> list[dict]:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    return data.get("pairs", [])


# --------------------------------------------------------------------------- #
# ConnectionManager -- 按 game_id + seat 路由
# --------------------------------------------------------------------------- #
class ConnectionManager:
    def __init__(self):
        self.conns: dict[str, dict[int, WebSocket]] = {}   # game_id -> seat -> ws
        self._ip_connections: dict[str, int] = {}  # IP -> 连接数
        self.MAX_CONNECTIONS_PER_IP = 3  # 每个IP最多3个连接
        self.MAX_TOTAL_CONNECTIONS = 1000  # 全局最大连接数

    def get_total_connections(self) -> int:
        """获取总连接数"""
        return sum(len(seats) for seats in self.conns.values())

    async def connect(self, game_id: str, seat: int, ws: WebSocket) -> bool:
        """连接（带限制），返回是否成功"""
        client_ip = ws.client.host

        # 全局连接数检查
        if self.get_total_connections() >= self.MAX_TOTAL_CONNECTIONS:
            try:
                await ws.send_json({
                    "type": "error",
                    "message": "服务器连接已满，请稍后重试"
                })
            except Exception:
                pass
            logger.warning(f"全局连接数已满: {self.get_total_connections()}")
            return False

        # IP连接数检查
        ip_count = self._ip_connections.get(client_ip, 0)
        if ip_count >= self.MAX_CONNECTIONS_PER_IP:
            try:
                await ws.send_json({
                    "type": "error",
                    "message": "该IP连接数已达上限"
                })
            except Exception:
                pass
            logger.warning(f"IP {client_ip} 连接数超限: {ip_count}")
            return False

        # 建立连接
        self.conns.setdefault(game_id, {})[seat] = ws

        # 更新IP连接计数
        self._ip_connections[client_ip] = self._ip_connections.get(client_ip, 0) + 1

        return True

    def disconnect(self, game_id: str, seat: int):
        ws = self.conns.get(game_id, {}).get(seat)
        if ws:
            client_ip = ws.client.host
            # 减少IP连接计数
            if client_ip in self._ip_connections:
                self._ip_connections[client_ip] -= 1
                if self._ip_connections[client_ip] <= 0:
                    del self._ip_connections[client_ip]

        self.conns.get(game_id, {}).pop(seat, None)

    async def send_to_seat(self, game_id: str, seat: int, msg: dict):
        ws = self.conns.get(game_id, {}).get(seat)
        if ws is None:
            return
        try:
            await ws.send_json(msg)
        except Exception:
            logger.debug("send_to_seat failed game=%s seat=%d", game_id, seat)

    async def send_to_others(self, game_id: str, except_seat: int, msg: dict):
        for seat, ws in list(self.conns.get(game_id, {}).items()):
            if seat == except_seat:
                continue
            try:
                await ws.send_json(msg)
            except Exception:
                pass

    async def broadcast(self, game_id: str, msg: dict):
        for seat, ws in list(self.conns.get(game_id, {}).items()):
            try:
                await ws.send_json(msg)
            except Exception:
                pass


# --------------------------------------------------------------------------- #
# UndercoverGame -- 游戏状态
# --------------------------------------------------------------------------- #
class UndercoverGame:
    def __init__(self, game_id: str, players: list[Player], config: GameConfig, word_pair: dict):
        self.game_id = game_id
        self.config = config
        self.word_pair = word_pair
        self.players: dict[int, Player] = {p.seat: p for p in players}
        self.civilian_word: str = ""
        self.undercover_word: str = ""
        self.undercover_seats: set[int] = set()
        self.phase: str = "DEALING"             # DEALING/SPEECH/VOTE/RUNOFF/ENDED
        self.round: int = 0
        self.consecutive_ties: int = 0
        self.is_runoff_pending: bool = False
        self.tie_candidates: list[int] = []
        self.speech_history: list[dict] = []
        self.vote_history: list[dict] = []
        self.current_votes: dict[int, int] = {}   # voter_seat -> target_seat
        self.voted_seats: set[int] = set()
        self._vote_resolved: bool = False
        self._vote_lock = asyncio.Lock()
        self._vote_timer: asyncio.Task | None = None
        self.ended: bool = False
        self.deal()

    # ---- 发牌 ----
    def deal(self):
        a, b = self.word_pair["word_a"], self.word_pair["word_b"]
        if random.random() < 0.5:
            self.civilian_word, self.undercover_word = a, b
        else:
            self.civilian_word, self.undercover_word = b, a
        n = len(self.players)
        uc_count = self.undercover_count(n)
        seats = list(self.players.keys())
        random.shuffle(seats)
        self.undercover_seats = set(seats[:uc_count])
        for seat, p in self.players.items():
            if seat in self.undercover_seats:
                p.identity = "UNDERCOVER"
                p.assigned_word = self.undercover_word
            else:
                p.identity = "CIVILIAN"
                p.assigned_word = self.civilian_word
        # 第一个加入者为房主
        first_seat = sorted(self.players.keys())[0]
        self.players[first_seat].is_host = True

    @staticmethod
    def undercover_count(n: int) -> int:
        """V8.1 推荐：4~6 人 1 卧，7~8 人 2 卧"""
        return 1 if n <= 6 else 2

    # ---- 查询 ----
    def alive_seats(self) -> list[int]:
        return [s for s, p in self.players.items() if p.is_alive]

    def player_by_seat(self, seat: int) -> Player | None:
        return self.players.get(seat)

    def speech_order_for_round(self) -> list[int]:
        alive = self.alive_seats()
        if not alive:
            return []
        n = len(alive)
        start_idx = (self.round - 1) % n          # 每轮起始座位轮转
        return alive[start_idx:] + alive[:start_idx]

    def record_speech(self, seat: int, content: str, status: str, index: int):
        self.speech_history.append({
            "round": self.round, "seat": seat, "content": content,
            "status": status, "index": index})

    def candidates_for_vote(self) -> list[int]:
        if self.is_runoff_pending and self.tie_candidates:
            return [s for s in self.tie_candidates if self.players[s].is_alive]
        return self.alive_seats()

    # ---- 投票计票 ----
    @staticmethod
    def resolve_vote(tally: dict[int, int]) -> tuple[str, int | None, list[int]]:
        """返回 (result, eliminated_seat, tied_seats)
        result: "out"（有人出局或全弃权无人出局）/ "tie" """
        valid = {s: c for s, c in tally.items() if c > 0}
        if not valid:
            return ("out", None, [])              # 全弃权 -> 无人出局，非平票
        max_v = max(valid.values())
        tied = [s for s, c in valid.items() if c == max_v]
        if len(tied) == 1:
            return ("out", tied[0], [])
        return ("tie", None, tied)

    def check_end(self) -> tuple[bool, str | None]:
        alive_uc = [s for s in self.undercover_seats if self.players[s].is_alive]
        alive_civ = [s for s in self.players
                     if s not in self.undercover_seats and self.players[s].is_alive]
        if len(alive_uc) == 0:
            return (True, "civilians")
        if len(alive_uc) >= len(alive_civ):
            return (True, "undercover")
        return (False, None)


# --------------------------------------------------------------------------- #
# GameOrchestrator -- 阶段流转 + 投票 + 结算
# --------------------------------------------------------------------------- #
class GameOrchestrator:
    def __init__(self, game: UndercoverGame, manager: ConnectionManager,
                 on_game_over):
        self.game = game
        self.manager = manager
        self.on_game_over = on_game_over
        self.speech_ctrl: SpeechController | None = None
        self._vote_deadline: int | None = None

    # ---- 开局 ----
    async def start(self):
        await self.manager.broadcast(self.game.game_id, {
            "type": "game_start", "round": 0,
            "total_seats": len(self.game.players),
            "undercover_count": len(self.game.undercover_seats)})
        # 私密下发词卡（AI 额外下发 identity 供人格注入；人类不下发以保身份隔离）
        for seat, p in self.game.players.items():
            msg: dict[str, Any] = {"type": "deal_card", "word": p.assigned_word}
            if p.client_role == "ai":
                msg["identity"] = p.identity
            await self.manager.send_to_seat(self.game.game_id, seat, msg)
        await asyncio.sleep(1.0)   # 留给前端渲染词卡
        await self.begin_speech_round()

    # ---- 发言阶段 ----
    async def begin_speech_round(self):
        self.game.round += 1
        self.game.phase = "SPEECH"
        self.speech_ctrl = SpeechController(
            self.game, self.manager, on_complete=self.on_speech_round_done)
        await self.speech_ctrl.start_round()

    async def on_speech_round_done(self):
        await self.begin_voting()

    async def on_submit_speech(self, seat: int, content: str):
        if self.speech_ctrl:
            consumed = await self.speech_ctrl.on_speech(seat, content)
            if not consumed:
                # Speech was invalid (wrong seat or round already ended)
                await self.manager.send_to_seat(self.game.game_id, seat, {
                    "type": "error",
                    "message": "发言无效：不是你的回合或本轮已结束"
                })

    # ---- 投票阶段 ----
    async def begin_voting(self):
        self.game.phase = "RUNOFF" if self.game.is_runoff_pending else "VOTE"
        self.game.current_votes = {}
        self.game.voted_seats = set()
        self.game._vote_resolved = False
        time_limit = (self.game.config.runoff_vote_time_limit_sec
                      if self.game.is_runoff_pending else self.game.config.vote_time_limit_sec)
        deadline = now_ms() + time_limit * 1000
        self._vote_deadline = deadline
        candidates = self.game.candidates_for_vote()
        await self.manager.broadcast(self.game.game_id, {
            "type": "phase_change", "phase": self.game.phase.lower(),
            "round": self.game.round, "deadline_ts": deadline,
            "duration_ms": time_limit * 1000,
            "is_runoff": self.game.is_runoff_pending,
            "tie_candidates": list(self.game.tie_candidates) if self.game.is_runoff_pending else []})
        cand_list = [{"seat": s, "name": self.game.players[s].name} for s in candidates]
        for seat in self.game.alive_seats():
            await self.manager.send_to_seat(self.game.game_id, seat, {
                "type": "request_action", "action_type": "vote",
                "deadline_ts": deadline, "duration_ms": time_limit * 1000,
                "candidates": cand_list,
                "round": self.game.round, "phase": self.game.phase.lower()})
        self.game._vote_timer = asyncio.create_task(self._vote_timeout(deadline))

    async def on_submit_vote(self, voter_seat: int, target_seat: Any):
        async with self.game._vote_lock:
            if self.game._vote_resolved:
                return
            voter = self.game.player_by_seat(voter_seat)
            if not voter or not voter.is_alive:
                return
            if voter_seat in self.game.voted_seats:
                await self.manager.send_to_seat(self.game.game_id, voter_seat, {
                    "type": "error", "code": "VOTE_LOCKED", "message": "已投票，不可更改"})
                return
            try:
                target_seat = int(target_seat)
            except (TypeError, ValueError):
                target_seat = -1
            candidates = self.game.candidates_for_vote()
            if target_seat not in candidates or target_seat == voter_seat:
                await self.manager.send_to_seat(self.game.game_id, voter_seat, {
                    "type": "error", "code": "INVALID_TARGET",
                    "message": "投票目标无效（不能投自己或非候选人）"})
                return
            self.game.current_votes[voter_seat] = target_seat
            self.game.voted_seats.add(voter_seat)
            voter.stats["votes_cast"] += 1
            await self.manager.send_to_seat(self.game.game_id, voter_seat, {
                "type": "vote_ack", "ok": True, "target_seat": target_seat, "locked": True})
            await self.manager.broadcast(self.game.game_id, {
                "type": "vote_cast_update", "voter_seat": voter_seat})   # 仅公告"已投票"，不公开投谁
            if len(self.game.voted_seats) == len(self.game.alive_seats()):
                if self.game._vote_timer and not self.game._vote_timer.done():
                    self.game._vote_timer.cancel()
                await self._resolve()                  # 锁内直接结算

    async def _vote_timeout(self, deadline: int):
        try:
            await asyncio.sleep(max(0.0, (deadline - now_ms()) / 1000.0))
        except asyncio.CancelledError:
            return
        async with self.game._vote_lock:
            if self.game._vote_resolved:
                return
            for seat in self.game.alive_seats():
                if seat not in self.game.voted_seats:
                    self.game.player_by_seat(seat).stats["vote_timeouts"] += 1
            await self._resolve()                      # 锁内结算（超时弃权）

    async def _resolve(self):
        """结算。调用方须持有 self.game._vote_lock。"""
        if self.game._vote_resolved:
            return
        self.game._vote_resolved = True
        if self.game._vote_timer and not self.game._vote_timer.done():
            self.game._vote_timer.cancel()

        candidates = self.game.candidates_for_vote()
        tally_map = {c: {"seat": c, "count": 0, "voters": []} for c in candidates}
        for v, t in self.game.current_votes.items():
            if t in tally_map:
                tally_map[t]["count"] += 1
                tally_map[t]["voters"].append(v)
        abstain = len(self.game.alive_seats()) - len(self.game.current_votes)
        tally = {c: d["count"] for c, d in tally_map.items()}
        result, eliminated, tied = UndercoverGame.resolve_vote(tally)

        # 出局与计数
        if result == "out":
            if eliminated is not None:
                self.game.players[eliminated].is_alive = False
            self.game.consecutive_ties = 0
            self.game.is_runoff_pending = False
            self.game.tie_candidates = []
        elif result == "tie":
            if self.game.is_runoff_pending:
                # 二次投票仍平票 -> 无人出局，计数清零
                self.game.is_runoff_pending = False
                self.game.consecutive_ties = 0
                self.game.tie_candidates = []
            else:
                self.game.consecutive_ties += 1

        over, winner = self.game.check_end()
        next_phase = "game_over" if over else (
            "runoff" if (result == "tie" and self.game.consecutive_ties >= 3
                         and not self.game.is_runoff_pending) else "speech")

        vote_result = {
            "type": "vote_result", "round": self.game.round,
            "phase": self.game.phase.lower(),
            "tally": list(tally_map.values()), "abstain": abstain,
            "eliminated_seat": eliminated,
            "eliminated_word": (self.game.players[eliminated].assigned_word
                                if eliminated is not None else None),
            "eliminated_is_undercover": (eliminated in self.game.undercover_seats
                                         if eliminated is not None else None),
            "is_tie": result == "tie", "tied_seats": tied,
            "alive_seats": self.game.alive_seats(), "next_phase": next_phase}
        self.game.vote_history.append(vote_result)
        await self.manager.broadcast(self.game.game_id, vote_result)

        if over:
            await self._game_over(winner)
            return

        # 触发二次投票
        if result == "tie" and self.game.consecutive_ties >= 3 and not self.game.is_runoff_pending:
            self.game.is_runoff_pending = True
            self.game.tie_candidates = tied
            await asyncio.sleep(2.0)
            await self.begin_voting()
            return

        # 普通流程：进入下一轮发言
        await asyncio.sleep(2.5)
        await self.begin_speech_round()

    async def _game_over(self, winner: str):
        self.game.phase = "ENDED"
        self.game.ended = True
        words = {s: p.assigned_word for s, p in self.game.players.items()}
        identities = {s: (s in self.game.undercover_seats) for s in self.game.players}
        await self.manager.broadcast(self.game.game_id, {
            "type": "game_over", "winner": winner,
            "reason": "undercover_eliminated" if winner == "civilians" else "undercover_majority",
            "words": words, "identities": identities,
            "rounds_played": self.game.round})
        await self.on_game_over(self.game)

    # ---- 断线重连快照 ----
    async def send_state_sync(self, player: Player, ws: WebSocket):
        g = self.game
        cur_seat = self.speech_ctrl.current_seat if (g.phase == "SPEECH" and self.speech_ctrl) else None
        # 当前动作的截止/时长/候选（供前端重连恢复输入态与倒计时）
        deadline_ts = None
        duration_ms = None
        candidates = None
        my_vote = None
        if g.phase == "SPEECH" and self.speech_ctrl and self.speech_ctrl.current_deadline:
            deadline_ts = self.speech_ctrl.current_deadline
            duration_ms = g.config.speech_time_limit_sec * 1000
        elif g.phase in ("VOTE", "RUNOFF"):
            deadline_ts = self._vote_deadline
            limit = (g.config.runoff_vote_time_limit_sec if g.is_runoff_pending
                     else g.config.vote_time_limit_sec)
            duration_ms = limit * 1000
            candidates = [{"seat": s, "name": g.players[s].name} for s in g.candidates_for_vote()]
            my_vote = g.current_votes.get(player.seat)
        snapshot = {
            "type": "state_sync", "game_id": g.game_id, "your_seat": player.seat,
            "your_word": player.assigned_word,
            "your_identity": player.identity if player.client_role == "ai" else None,
            "phase": g.phase.lower(), "round": g.round, "current_seat": cur_seat,
            "deadline_ts": deadline_ts, "duration_ms": duration_ms,
            "candidates": candidates, "my_vote": my_vote,
            "alive_seats": g.alive_seats(),
            "seats": [{"seat": p.seat, "name": p.name, "is_ai": p.client_role == "ai",
                       "alive": p.is_alive} for p in g.players.values()],
            "speech_history": g.speech_history,
            "is_runoff": g.is_runoff_pending, "tie_candidates": list(g.tie_candidates),
            "voted": player.seat in g.voted_seats if g.phase in ("VOTE", "RUNOFF") else False,
            "ended": g.ended}
        try:
            await ws.send_json(snapshot)
        except Exception:
            pass


# --------------------------------------------------------------------------- #
# MatchMaker -- 匹配队列
# --------------------------------------------------------------------------- #
class MatchMaker:
    def __init__(self, manager: ConnectionManager, config: GameConfig,
                 word_pairs: list[dict]):
        self.manager = manager
        self.config = config
        self.word_pairs = word_pairs
        self.queue: list[dict] = []                # 待匹配 entries（公共匹配队列）
        self._pending: dict[str, dict] = {}        # token -> entry（含未匹配）
        self.games: dict[str, UndercoverGame] = {}
        self.orchestrators: dict[str, GameOrchestrator] = {}
        self.ws_registry: dict[WebSocket, tuple[str, int] | None] = {}   # ws -> (game_id, seat) | None
        self._lock = asyncio.Lock()

        # 房间系统
        self.rooms: dict[str, list[dict]] = {}     # room_code -> [entries]
        self._used_room_codes: set[str] = set()    # 已使用的房间号（防重复）

        # 安全限制
        self._ip_room_count: dict[str, int] = {}  # IP -> 创建的房间数
        self._ip_join_attempts: dict[str, list[float]] = {}  # IP -> [尝试加入时间戳]
        self.MAX_ROOMS_PER_IP = 2  # 每个IP最多创建2个房间
        self.MAX_JOIN_ATTEMPTS_PER_MINUTE = 30  # 每分钟最多尝试加入30次

    def _generate_room_code(self) -> str:
        """生成4位数字房间号"""
        for _ in range(100):  # 最多尝试100次
            code = str(random.randint(1000, 9999))
            if code not in self._used_room_codes:
                self._used_room_codes.add(code)
                return code
        # 如果100次都重复，从未使用的号码中随机选一个
        all_codes = set(str(i) for i in range(1000, 10000))
        available = all_codes - self._used_room_codes
        if available:
            code = random.choice(list(available))
            self._used_room_codes.add(code)
            return code
        raise RuntimeError("所有房间号已用完")  # 理论上不会发生

    def find_in_games(self, token: str) -> tuple[UndercoverGame | None, Player | None]:
        for g in self.games.values():
            for p in g.players.values():
                if p.token == token:
                    return g, p
        return None, None

    async def check_room_creation_limit(self, ip: str) -> bool:
        """检查IP创建房间限制"""
        count = self._ip_room_count.get(ip, 0)
        if count >= self.MAX_ROOMS_PER_IP:
            logger.warning(f"IP {ip} 房间创建数已达上限: {count}")
            return False
        return True

    async def check_join_rate_limit(self, ip: str) -> bool:
        """检查加入房间频率"""
        now = time.time()
        if ip not in self._ip_join_attempts:
            self._ip_join_attempts[ip] = []

        # 清理1分钟前的记录
        self._ip_join_attempts[ip] = [
            ts for ts in self._ip_join_attempts[ip]
            if now - ts < 60
        ]

        # 检查频率
        if len(self._ip_join_attempts[ip]) >= self.MAX_JOIN_ATTEMPTS_PER_MINUTE:
            logger.warning(f"IP {ip} 加入频率超限: {len(self._ip_join_attempts[ip])}/分钟")
            return False

        self._ip_join_attempts[ip].append(now)
        return True

    async def handle_join(self, ws: WebSocket, name: str, client_role: str, token: str | None, room_code: str | None = None):
        client_ip = ws.client.host

        async with self._lock:
            # 检查加入频率
            if not await self.check_join_rate_limit(client_ip):
                try:
                    await ws.send_json({
                        "type": "error",
                        "message": "操作过于频繁，请稍后重试"
                    })
                except Exception:
                    pass
                return

            # 重连到已存在游戏
            if token:
                g, p = self.find_in_games(token)
                if g and p:
                    success = await self.manager.connect(g.game_id, p.seat, ws)
                    if not success:
                        return
                    p.ws = ws
                    self.ws_registry[ws] = (g.game_id, p.seat)
                    await self.orchestrators[g.game_id].send_state_sync(p, ws)
                    logger.info("reconnect game=%s seat=%d", g.game_id, p.seat)
                    return
                # 重连到匹配队列或房间
                entry = self._pending.get(token)
                if entry:
                    entry["ws"] = ws
                    self.ws_registry[ws] = None
                    await self._send_queued(entry)
                    return

            # 新玩家
            pid = gen_id("p_")
            tok = token or gen_token()
            entry = {"player_id": pid, "name": name or "玩家", "client_role": client_role,
                     "token": tok, "ws": ws, "room_code": room_code, "ip": client_ip}
            self._pending[tok] = entry
            self.ws_registry[ws] = None

            # 房间模式
            if room_code:
                # 检查是否被锁定
                if await ROOM_ACCESS_TRACKER.is_locked_out(client_ip):
                    try:
                        await ws.send_json({
                            "type": "error",
                            "message": "尝试次数过多，请5分钟后再试"
                        })
                    except Exception:
                        pass
                    return

                # 加入指定房间
                if room_code not in self.rooms:
                    # 记录失败尝试
                    is_locked = await ROOM_ACCESS_TRACKER.record_failed_attempt(client_ip, room_code)

                    # 房间不存在，返回错误
                    try:
                        if is_locked:
                            await ws.send_json({
                                "type": "error",
                                "message": "尝试次数过多，已被暂时锁定"
                            })
                        else:
                            await ws.send_json({
                                "type": "error",
                                "message": f"房间 {room_code} 不存在，请检查房间号"
                            })
                    except Exception:
                        pass
                    logger.info("尝试加入不存在的房间 room=%s IP=%s", room_code, client_ip)
                    return

                # 成功加入，清除失败记录
                await ROOM_ACCESS_TRACKER.clear_attempts(client_ip)

                self.rooms[room_code].append(entry)
                await self._send_queued(entry)
                logger.info("加入房间 room=%s 当前人数=%d IP=%s", room_code, len(self.rooms[room_code]), client_ip)

                # 通知房间内所有玩家更新成员列表
                await self._broadcast_room_update(room_code)

                # 检查是否满员
                if len(self.rooms[room_code]) >= self.config.target_players:
                    await self._create_game_from_room(room_code)
            else:
                # 开房间 - 检查限制
                if not await self.check_room_creation_limit(client_ip):
                    try:
                        await ws.send_json({
                            "type": "error",
                            "message": f"每个IP最多创建{self.MAX_ROOMS_PER_IP}个房间"
                        })
                    except Exception:
                        pass
                    return

                # 公共匹配队列模式（开房间）
                # 生成房间号
                new_room_code = self._generate_room_code()
                entry["room_code"] = new_room_code
                self.rooms[new_room_code] = [entry]

                # 更新IP房间计数
                self._ip_room_count[client_ip] = self._ip_room_count.get(client_ip, 0) + 1

                await self._send_queued(entry)
                logger.info("开房间 room=%s 创建者=%s IP=%s", new_room_code, name, client_ip)

    async def handle_start_now(self, ws: WebSocket, room_code: str | None):
        """房主立即开始游戏"""
        async with self._lock:
            if not room_code or room_code not in self.rooms:
                try:
                    await ws.send_json({
                        "type": "error",
                        "message": "房间不存在"
                    })
                except Exception:
                    pass
                return

            room_entries = self.rooms[room_code]

            # 验证是否是房主
            requester_entry = None
            for entry in room_entries:
                if entry["ws"] == ws:
                    requester_entry = entry
                    break

            if not requester_entry or room_entries[0] != requester_entry:
                try:
                    await ws.send_json({
                        "type": "error",
                        "message": "只有房主可以开始游戏"
                    })
                except Exception:
                    pass
                return

            # 检查人数
            if len(room_entries) < 3:
                try:
                    await ws.send_json({
                        "type": "error",
                        "message": "至少需要3名玩家才能开始游戏"
                    })
                except Exception:
                    pass
                return

            # 立即创建游戏
            logger.info("房主手动开始游戏 room=%s 人数=%d", room_code, len(room_entries))
            await self._create_game_from_room(room_code)

    async def _send_queued(self, entry: dict):
        try:
            room_code = entry.get("room_code")
            if room_code:
                # 房间模式
                room_entries = self.rooms.get(room_code, [])
                # 构建成员列表
                members = []
                for i, e in enumerate(room_entries):
                    members.append({
                        "name": e["name"],
                        "is_owner": i == 0,  # 第一个玩家是房主
                        "client_role": e.get("client_role", "human")
                    })

                await entry["ws"].send_json({
                    "type": "match_queued",
                    "token": entry["token"],
                    "position": len(room_entries),
                    "need": max(0, self.config.target_players - len(room_entries)),
                    "room_code": room_code,
                    "members": members  # 添加成员列表
                })
            else:
                # 公共队列模式（不应该走到这里）
                await entry["ws"].send_json({
                    "type": "match_queued",
                    "token": entry["token"],
                    "position": self.queue.index(entry) + 1 if entry in self.queue else 1,
                    "need": max(0, self.config.target_players - len(self.queue))
                })
        except Exception as e:
            logger.error("发送匹配状态失败: %s", e)

    async def _broadcast_room_update(self, room_code: str):
        """向房间内所有玩家广播成员更新"""
        room_entries = self.rooms.get(room_code, [])
        if not room_entries:
            return

        # 构建成员列表
        members = []
        for i, e in enumerate(room_entries):
            members.append({
                "name": e["name"],
                "is_owner": i == 0,
                "client_role": e.get("client_role", "human")
            })

        # 广播给房间内所有玩家
        for entry in room_entries:
            try:
                await entry["ws"].send_json({
                    "type": "room_update",
                    "room_code": room_code,
                    "members": members,
                    "position": len(room_entries),
                    "need": max(0, self.config.target_players - len(room_entries))
                })
            except Exception as e:
                logger.error("广播房间更新失败: %s", e)

    async def _create_game(self):
        entries = self.queue[:self.config.target_players]
        self.queue = self.queue[self.config.target_players:]
        game_id = gen_id("g_")
        seats = list(range(len(entries)))
        random.shuffle(seats)
        players = []
        for i, e in enumerate(entries):
            p = Player(player_id=e["player_id"], seat=seats[i], name=e["name"],
                       client_role=e["client_role"], token=e["token"])
            players.append(p)
        wp = random.choice(self.word_pairs)
        game = UndercoverGame(game_id, players, self.config, wp)
        self.games[game_id] = game

        async def _on_game_over(g):
            logger.info("game over game=%s winner decided", g.game_id)

        orch = GameOrchestrator(game, self.manager, on_game_over=_on_game_over)
        self.orchestrators[game_id] = orch

        seats_info = [{"seat": p.seat, "name": p.name, "is_ai": p.client_role == "ai",
                       "alive": True} for p in players]

        # Create lookup dict for O(n) instead of O(n²)
        entries_by_player_id = {e["player_id"]: e for e in entries}

        for p in players:
            e = entries_by_player_id[p.player_id]
            await self.manager.connect(game_id, p.seat, e["ws"])
            self.ws_registry[e["ws"]] = (game_id, p.seat)
            self._pending.pop(e["token"], None)
            await self.manager.send_to_seat(game_id, p.seat, {
                "type": "match_success", "game_id": game_id, "your_seat": p.seat,
                "seats": seats_info})
        logger.info("game created game=%s players=%d undercover=%d",
                    game_id, len(players), len(game.undercover_seats))
        await orch.start()

    async def _create_game_from_room(self, room_code: str):
        """从房间创建游戏"""
        entries = self.rooms[room_code][:self.config.target_players]

        # 减少房主的房间计数
        if entries:
            owner_ip = entries[0].get("ip")
            if owner_ip and owner_ip in self._ip_room_count:
                self._ip_room_count[owner_ip] -= 1
                if self._ip_room_count[owner_ip] <= 0:
                    del self._ip_room_count[owner_ip]

        # 从房间中移除这些玩家
        del self.rooms[room_code]
        # 释放房间号
        self._used_room_codes.discard(room_code)

        game_id = gen_id("g_")
        seats = list(range(len(entries)))
        random.shuffle(seats)
        players = []
        for i, e in enumerate(entries):
            p = Player(player_id=e["player_id"], seat=seats[i], name=e["name"],
                       client_role=e["client_role"], token=e["token"])
            players.append(p)
        wp = random.choice(self.word_pairs)
        game = UndercoverGame(game_id, players, self.config, wp)
        self.games[game_id] = game

        async def _on_game_over(g):
            logger.info("game over game=%s winner decided", g.game_id)

        orch = GameOrchestrator(game, self.manager, on_game_over=_on_game_over)
        self.orchestrators[game_id] = orch

        seats_info = [{"seat": p.seat, "name": p.name, "is_ai": p.client_role == "ai",
                       "alive": True} for p in players]

        # Create lookup dict for O(n) instead of O(n²)
        entries_by_player_id = {e["player_id"]: e for e in entries}

        for p in players:
            e = entries_by_player_id[p.player_id]
            await self.manager.connect(game_id, p.seat, e["ws"])
            self.ws_registry[e["ws"]] = (game_id, p.seat)
            self._pending.pop(e["token"], None)
            await self.manager.send_to_seat(game_id, p.seat, {
                "type": "match_success", "game_id": game_id, "your_seat": p.seat,
                "seats": seats_info})
        logger.info("game created from room=%s game=%s players=%d undercover=%d",
                    room_code, game_id, len(players), len(game.undercover_seats))
        await orch.start()

    def remove_queued_ws(self, ws: WebSocket):
        # 从公共队列中移除
        for e in list(self.queue):
            if e["ws"] is ws:
                self.queue.remove(e)
                self._pending.pop(e["token"], None)
                return
        # 从房间中移除
        for room_code, entries in list(self.rooms.items()):
            for e in list(entries):
                if e["ws"] is ws:
                    entries.remove(e)
                    self._pending.pop(e["token"], None)
                    # 如果房间空了，删除房间并释放房间号
                    if not entries:
                        del self.rooms[room_code]
                        self._used_room_codes.discard(room_code)
                        logger.info("房间 %s 已清空", room_code)
                    else:
                        # 房间还有人，广播更新
                        asyncio.create_task(self._broadcast_room_update(room_code))
                    return


# --------------------------------------------------------------------------- #
# FastAPI 应用
# --------------------------------------------------------------------------- #
BASE_DIR = Path(__file__).resolve().parent
CONFIG = GameConfig.from_env()
WORD_PAIRS = load_word_pairs(BASE_DIR / "word_pairs.json")
MANAGER = ConnectionManager()
MAKER = MatchMaker(MANAGER, CONFIG, WORD_PAIRS)

# 安全防护实例
SECRET_KEY = os.getenv("SECRET_KEY", secrets.token_hex(32))
CONNECTION_TRACKER = ConnectionTracker()
ROOM_ACCESS_TRACKER = RoomAccessTracker()
MESSAGE_LIMITER = MessageRateLimiter()
TOKEN_MANAGER = SecureTokenManager(SECRET_KEY)
ANTI_CHEAT = AntiCheatMonitor()

app = FastAPI(title="词语卧底 顺序打字对战版")

if (BASE_DIR / "static").exists():
    app.mount("/static", StaticFiles(directory=str(BASE_DIR / "static")), name="static")


@app.get("/")
async def index():
    p = BASE_DIR / "static" / "index.html"
    if p.exists():
        return FileResponse(str(p))
    return JSONResponse({"status": "ok", "msg": "Word Spy server running. Open /static/index.html"})


@app.get("/play")
async def play():
    return await index()


@app.get("/play")
async def play():
    return await index()


@app.get("/health")
async def health():
    return {"status": "ok", "games": len(MAKER.games), "queue": len(MAKER.queue),
            "target_players": CONFIG.target_players}


@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket):
    # 获取客户端IP
    client_ip = websocket.client.host

    # 速率限制检查
    if not await CONNECTION_TRACKER.check_rate_limit(client_ip, max_per_minute=20):
        await websocket.close(code=1008, reason="Too many connections")
        logger.warning(f"IP {client_ip} 连接过于频繁，已拒绝")
        return

    await websocket.accept()
    MAKER.ws_registry[websocket] = None
    try:
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            mtype = msg.get("type")

            if mtype == "ping":
                await websocket.send_json({"type": "pong", "server_ts": now_ms()})
                continue

            # 消息频率限制（除了ping和state_sync_request）
            if mtype not in ("ping", "state_sync_request"):
                # 使用IP作为标识符
                identifier = msg.get("token") or client_ip
                if not await MESSAGE_LIMITER.check_limit(identifier, max_per_minute=60):
                    await websocket.send_json({
                        "type": "error",
                        "message": "消息发送过于频繁"
                    })
                    continue

            info = MAKER.ws_registry.get(websocket)
            if info is None:
                # 未匹配：仅允许 join_match
                if mtype == "join_match":
                    await MAKER.handle_join(
                        websocket,
                        msg.get("player_name", "玩家"),
                        msg.get("client_role", "human"),
                        msg.get("token"),
                        msg.get("room_code"))  # 添加房间号参数
                elif mtype == "start_game_now":
                    # 房主立即开始游戏
                    await MAKER.handle_start_now(websocket, msg.get("room_code"))
                continue

            game_id, seat = info
            game = MAKER.games.get(game_id)
            orch = MAKER.orchestrators.get(game_id)
            if game is None or orch is None or game.ended:
                continue

            # 游戏中的反作弊检查
            player = game.players.get(seat)
            if player:
                if mtype == "submit_speech":
                    # 检查发言频率
                    if not await ANTI_CHEAT.check_speech_rate(player.player_id):
                        await websocket.send_json({
                            "type": "error",
                            "message": "发言过于频繁"
                        })
                        continue
                    await orch.on_submit_speech(seat, msg.get("content", ""))

                elif mtype == "submit_vote":
                    # 检查投票频率
                    if not await ANTI_CHEAT.check_vote_rate(player.player_id):
                        await websocket.send_json({
                            "type": "error",
                            "message": "投票过于频繁"
                        })
                        continue
                    await orch.on_submit_vote(seat, msg.get("target_seat"))

                elif mtype == "state_sync_request":
                    await orch.send_state_sync(player, websocket)

    except WebSocketDisconnect:
        logger.info("ws disconnect IP=%s", client_ip)
    except Exception:
        logger.exception("ws endpoint error IP=%s", client_ip)
    finally:
        info = MAKER.ws_registry.pop(websocket, None)
        if info:
            game_id, seat = info
            MANAGER.disconnect(game_id, seat)
            # 保留游戏状态以支持重连；玩家断线期间若轮到其行动，超时机制会兜底
        else:
            MAKER.remove_queued_ws(websocket)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("undercover_server:app", host="0.0.0.0", port=18000, workers=1)
