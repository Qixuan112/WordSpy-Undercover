"""ws_client.py -- 游戏服务器 WebSocket 客户端

借鉴 KiraAI core/adapter/src/qq/napcat_client/client.py 的连接/重连/收发范式，
但方向相反：作为客户端主动连接词语卧底游戏服务器。注册时发送 player_type=ai。
"""
from __future__ import annotations

import asyncio
import json
import logging

try:
    import websockets
except ImportError:  # pragma: no cover
    websockets = None

logger = logging.getLogger("undercover.ws")


class GameWSClient:
    def __init__(self, server_url: str, access_token: str, player_name: str,
                 on_message, reconnect_interval: float = 5.0):
        """
        :param on_message: async callable(dict) -> None，每收到一条服务端消息调用
        """
        self.server_url = server_url
        self.access_token = access_token or ""
        self.player_name = player_name
        self.on_message = on_message
        self.reconnect_interval = reconnect_interval
        self._ws = None
        self._stop = asyncio.Event()
        self._send_lock = asyncio.Lock()

    async def run(self):
        if websockets is None:
            logger.error("websockets 库未安装，AI 插件无法连接游戏服务器")
            return
        while not self._stop.is_set():
            try:
                await self._connect_loop()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("ws client loop error")
            if self._stop.is_set():
                break
            # 重连退避
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.reconnect_interval)
            except asyncio.TimeoutError:
                continue

    async def _connect_loop(self):
        logger.info("[Undercover] connecting to %s", self.server_url)
        async with websockets.connect(
                self.server_url,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5) as ws:
            self._ws = ws
            await self._send({
                "type": "join_match",
                "player_name": self.player_name,
                "client_role": "ai",
                "token": self.access_token or None,
            })
            logger.info("[Undercover] registered as ai player '%s'", self.player_name)
            async for raw in ws:
                if self._stop.is_set():
                    break
                try:
                    msg = json.loads(raw)
                except (json.JSONDecodeError, TypeError):
                    continue
                try:
                    await self.on_message(msg)
                except Exception:
                    logger.exception("[Undercover] on_message handler error")
        async with self._send_lock:
            self._ws = None

    async def send(self, msg: dict):
        async with self._send_lock:
            if self._ws is None:
                return False
            try:
                await self._ws.send(json.dumps(msg, ensure_ascii=False))
                return True
            except Exception:
                logger.debug("[Undercover] send failed: %s", msg.get("type"))
                return False

    async def _send(self, msg: dict):
        await self.send(msg)

    async def close(self):
        self._stop.set()
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
