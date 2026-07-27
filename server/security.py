"""security.py - 安全防护模块

包含:
- IP速率限制
- 连接数追踪
- 房间访问控制
- 消息频率限制
- Token签名验证
"""
import time
import asyncio
import hashlib
import hmac
import secrets
from typing import Optional
import logging

logger = logging.getLogger("undercover.security")


class ConnectionTracker:
    """WebSocket 连接追踪器"""

    def __init__(self):
        self._connections: dict[str, list[float]] = {}  # IP -> [timestamps]
        self._lock = asyncio.Lock()

    async def check_rate_limit(self, ip: str, max_per_minute: int = 20) -> bool:
        """检查IP连接频率"""
        async with self._lock:
            now = time.time()
            # 清理1分钟前的记录
            if ip in self._connections:
                self._connections[ip] = [
                    ts for ts in self._connections[ip]
                    if now - ts < 60
                ]
            else:
                self._connections[ip] = []

            # 检查是否超限
            if len(self._connections[ip]) >= max_per_minute:
                logger.warning(f"IP {ip} 连接频率超限: {len(self._connections[ip])}/分钟")
                return False

            self._connections[ip].append(now)
            return True

    async def get_connection_count(self, ip: str) -> int:
        """获取IP当前连接数"""
        async with self._lock:
            now = time.time()
            if ip in self._connections:
                self._connections[ip] = [
                    ts for ts in self._connections[ip]
                    if now - ts < 60
                ]
                return len(self._connections[ip])
            return 0


class RoomAccessTracker:
    """房间访问追踪器（防枚举攻击）"""

    def __init__(self):
        self._failed_attempts: dict[str, list[tuple[str, float]]] = {}  # IP -> [(room_code, timestamp)]
        self._lock = asyncio.Lock()
        self.MAX_FAILED_ATTEMPTS = 5  # 最多5次失败尝试
        self.LOCKOUT_DURATION = 300  # 锁定5分钟

    async def record_failed_attempt(self, ip: str, room_code: str) -> bool:
        """记录失败尝试，返回是否应该锁定"""
        async with self._lock:
            now = time.time()

            if ip not in self._failed_attempts:
                self._failed_attempts[ip] = []

            # 清理5分钟前的记录
            self._failed_attempts[ip] = [
                (code, ts) for code, ts in self._failed_attempts[ip]
                if now - ts < self.LOCKOUT_DURATION
            ]

            # 记录本次失败
            self._failed_attempts[ip].append((room_code, now))

            # 检查是否超过阈值
            is_locked = len(self._failed_attempts[ip]) >= self.MAX_FAILED_ATTEMPTS
            if is_locked:
                logger.warning(f"IP {ip} 因多次尝试失败被锁定: {len(self._failed_attempts[ip])}次")
            return is_locked

    async def is_locked_out(self, ip: str) -> bool:
        """检查IP是否被锁定"""
        async with self._lock:
            now = time.time()

            if ip not in self._failed_attempts:
                return False

            # 清理过期记录
            self._failed_attempts[ip] = [
                (code, ts) for code, ts in self._failed_attempts[ip]
                if now - ts < self.LOCKOUT_DURATION
            ]

            return len(self._failed_attempts[ip]) >= self.MAX_FAILED_ATTEMPTS

    async def clear_attempts(self, ip: str):
        """清除记录（成功加入后）"""
        async with self._lock:
            if ip in self._failed_attempts:
                del self._failed_attempts[ip]


class MessageRateLimiter:
    """消息频率限制器"""

    def __init__(self):
        self._message_times: dict[str, list[float]] = {}  # identifier -> [timestamps]
        self._lock = asyncio.Lock()

    async def check_limit(self, identifier: str, max_per_minute: int = 60) -> bool:
        """检查消息频率"""
        async with self._lock:
            now = time.time()
            if identifier not in self._message_times:
                self._message_times[identifier] = []

            # 清理1分钟前的记录
            self._message_times[identifier] = [
                ts for ts in self._message_times[identifier]
                if now - ts < 60
            ]

            # 检查频率
            if len(self._message_times[identifier]) >= max_per_minute:
                logger.warning(f"标识 {identifier[:8]}... 消息频率超限: {len(self._message_times[identifier])}/分钟")
                return False

            self._message_times[identifier].append(now)
            return True

    async def cleanup(self):
        """清理过期记录"""
        async with self._lock:
            now = time.time()
            for identifier in list(self._message_times.keys()):
                self._message_times[identifier] = [
                    ts for ts in self._message_times[identifier]
                    if now - ts < 60
                ]
                if not self._message_times[identifier]:
                    del self._message_times[identifier]


class SecureTokenManager:
    """安全Token管理器"""

    def __init__(self, secret_key: str):
        self.secret_key = secret_key.encode()

    def generate_token(self, player_id: str, timestamp: Optional[float] = None) -> str:
        """生成安全的token"""
        if timestamp is None:
            timestamp = time.time()

        # 组合数据
        random_part = secrets.token_hex(16)
        data = f"{player_id}:{timestamp:.0f}:{random_part}"

        # 生成签名
        signature = hmac.new(
            self.secret_key,
            data.encode(),
            hashlib.sha256
        ).hexdigest()

        # 返回 token = data:signature
        return f"{data}:{signature}"

    def verify_token(self, token: str, max_age: int = 86400) -> tuple[bool, Optional[str]]:
        """验证token，返回(是否有效, player_id)"""
        try:
            parts = token.split(":")
            if len(parts) != 4:
                return False, None

            player_id, timestamp_str, random_part, signature = parts

            # 验证时间戳
            timestamp = float(timestamp_str)
            if time.time() - timestamp > max_age:
                logger.warning(f"Token已过期: {player_id}")
                return False, None  # Token过期

            # 验证签名
            data = f"{player_id}:{timestamp_str}:{random_part}"
            expected_signature = hmac.new(
                self.secret_key,
                data.encode(),
                hashlib.sha256
            ).hexdigest()

            if not hmac.compare_digest(signature, expected_signature):
                logger.warning(f"Token签名无效: {player_id}")
                return False, None  # 签名无效

            return True, player_id

        except Exception as e:
            logger.error(f"Token验证异常: {e}")
            return False, None


class AntiCheatMonitor:
    """反作弊监控器"""

    def __init__(self):
        self._speech_times: dict[str, list[float]] = {}  # player_id -> [timestamps]
        self._vote_times: dict[str, list[float]] = {}
        self._lock = asyncio.Lock()

    async def check_speech_rate(self, player_id: str, max_per_10sec: int = 3) -> bool:
        """检查发言频率"""
        async with self._lock:
            now = time.time()
            if player_id not in self._speech_times:
                self._speech_times[player_id] = []

            # 清理10秒前的记录
            self._speech_times[player_id] = [
                ts for ts in self._speech_times[player_id]
                if now - ts < 10
            ]

            # 10秒内最多提交3次（防止刷屏）
            if len(self._speech_times[player_id]) >= max_per_10sec:
                logger.warning(f"玩家 {player_id} 发言过于频繁")
                return False

            self._speech_times[player_id].append(now)
            return True

    async def check_vote_rate(self, player_id: str, max_per_5sec: int = 2) -> bool:
        """检查投票频率"""
        async with self._lock:
            now = time.time()
            if player_id not in self._vote_times:
                self._vote_times[player_id] = []

            # 清理5秒前的记录
            self._vote_times[player_id] = [
                ts for ts in self._vote_times[player_id]
                if now - ts < 5
            ]

            # 5秒内最多投票2次
            if len(self._vote_times[player_id]) >= max_per_5sec:
                logger.warning(f"玩家 {player_id} 投票过于频繁")
                return False

            self._vote_times[player_id].append(now)
            return True
