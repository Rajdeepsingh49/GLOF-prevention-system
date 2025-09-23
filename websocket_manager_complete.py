# websocket_manager_complete_fixed_py39.py
"""
Production-ready, Python 3.9-compatible WebSocket connection manager for GLOF monitoring.
"""

import asyncio
import json
import logging
import time
import uuid
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set

from fastapi import WebSocket, WebSocketDisconnect
from pydantic import BaseModel

# Structured logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("websocket_manager.log", encoding="utf-8")
    ]
)
logger = logging.getLogger(__name__)


class MessageType(str, Enum):
    SENSOR_DATA = "sensor_data"
    ALERT = "alert"
    SYSTEM_STATUS = "system_status"
    USER_NOTIFICATION = "user_notification"
    HEARTBEAT = "heartbeat"
    ERROR = "error"
    SUBSCRIPTION_CONFIRMED = "subscription_confirmed"
    SUBSCRIPTION_REMOVED = "subscription_removed"
    SESSION_RESTORED = "session_restored"
    CONNECTION_INFO = "connection_info"


class ConnectionState(str, Enum):
    CONNECTING = "connecting"
    CONNECTED = "connected"
    DISCONNECTING = "disconnecting"
    DISCONNECTED = "disconnected"
    FAILED = "failed"


@dataclass
class SessionData:
    user_id: str
    subscriptions: Set[str] = field(default_factory=set)
    last_activity: datetime = field(default_factory=datetime.utcnow)
    connection_count: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "user_id": self.user_id,
            "subscriptions": list(self.subscriptions),
            "last_activity": self.last_activity.isoformat(),
            "connection_count": self.connection_count,
            "metadata": self.metadata,
        }


@dataclass
class ConnectionInfo:
    websocket: WebSocket
    user_id: str
    session_id: str
    connected_at: datetime
    state: ConnectionState = ConnectionState.CONNECTING
    subscriptions: Set[str] = field(default_factory=set)
    last_heartbeat: datetime = field(default_factory=datetime.utcnow)
    last_activity: datetime = field(default_factory=datetime.utcnow)
    message_count: int = 0
    error_count: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)
    reconnection_token: Optional[str] = None

    def add_subscription(self, topic: str) -> bool:
        if topic not in self.subscriptions:
            self.subscriptions.add(topic)
            self.last_activity = datetime.utcnow()
            return True
        return False

    def remove_subscription(self, topic: str) -> bool:
        if topic in self.subscriptions:
            self.subscriptions.remove(topic)
            self.last_activity = datetime.utcnow()
            return True
        return False

    def update_heartbeat(self) -> None:
        now = datetime.utcnow()
        self.last_heartbeat = now
        self.last_activity = now

    def increment_message_count(self) -> None:
        self.message_count += 1
        self.last_activity = datetime.utcnow()

    def increment_error_count(self) -> None:
        self.error_count += 1

    def is_healthy(self, heartbeat_timeout: int = 90) -> bool:
        delta = (datetime.utcnow() - self.last_heartbeat).total_seconds()
        return delta < heartbeat_timeout and self.state == ConnectionState.CONNECTED


class ConnectionStatistics(BaseModel):
    total_connections_ever: int = 0
    active_connections: int = 0
    unique_users: int = 0
    active_topics: int = 0
    messages_sent: int = 0
    messages_failed: int = 0
    heartbeats_sent: int = 0
    connections_dropped: int = 0
    sessions_restored: int = 0
    uptime_seconds: float = 0.0
    average_connections_per_user: float = 0.0


class ConnectionManager:
    def __init__(
        self,
        heartbeat_interval: int = 30,
        cleanup_interval: int = 300,
        session_timeout: int = 3600,
        max_reconnection_attempts: int = 3,
        message_queue_size: int = 1000,
    ) -> None:
        self.heartbeat_interval = heartbeat_interval
        self.cleanup_interval = cleanup_interval
        self.session_timeout = session_timeout
        self.max_reconnection_attempts = max_reconnection_attempts
        self.message_queue_size = message_queue_size

        self._initialization_time = time.time()

        # Locks
        self._connection_lock = asyncio.Lock()
        self._subscription_lock = asyncio.Lock()
        self._session_lock = asyncio.Lock()
        self._stats_lock = asyncio.Lock()

        # Stores
        self._active_connections: Dict[WebSocket, ConnectionInfo] = {}
        self._user_connections: Dict[str, Set[WebSocket]] = defaultdict(set)
        self._session_data: Dict[str, SessionData] = {}

        self._topic_subscriptions: Dict[str, Set[WebSocket]] = defaultdict(set)
        self._connection_subscriptions: Dict[WebSocket, Set[str]] = defaultdict(set)

        self._message_queues: Dict[WebSocket, deque] = defaultdict(
            lambda: deque(maxlen=self.message_queue_size)
        )

        self._stats = ConnectionStatistics()
        self._background_tasks: Set[asyncio.Task] = set()
        self._shutdown_event = asyncio.Event()
        self._message_handlers: Dict[str, Callable[[WebSocket, Dict[str, Any]], Awaitable[None]]] = {}

        logger.info(
            "ConnectionManager initialized | heartbeat_interval=%s cleanup_interval=%s session_timeout=%s",
            heartbeat_interval, cleanup_interval, session_timeout
        )

    async def _start_background_tasks(self) -> None:
        if not any(t for t in self._background_tasks if not t.done()):
            self._background_tasks.add(asyncio.create_task(self._heartbeat_loop()))
            self._background_tasks.add(asyncio.create_task(self._cleanup_loop()))
            logger.info("Background tasks started")

    async def _stop_background_tasks(self) -> None:
        for task in list(self._background_tasks):
            if not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._background_tasks.clear()
        logger.info("Background tasks stopped")

    async def connect(
        self,
        websocket: WebSocket,
        user_id: str,
        session_id: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Optional[ConnectionInfo]:
        try:
            await websocket.accept()
            if not session_id:
                session_id = str(uuid.uuid4())
            conn_info = ConnectionInfo(
                websocket=websocket,
                user_id=user_id,
                session_id=session_id,
                connected_at=datetime.utcnow(),
                state=ConnectionState.CONNECTING,
                metadata=metadata or {},
                reconnection_token=str(uuid.uuid4()),
            )
            async with self._connection_lock:
                self._active_connections[websocket] = conn_info
                self._user_connections[user_id].add(websocket)
                async with self._stats_lock:
                    self._stats.total_connections_ever += 1
                    self._stats.active_connections = len(self._active_connections)
                    self._stats.unique_users = len(self._user_connections)
                    if self._stats.unique_users > 0:
                        self._stats.average_connections_per_user = (
                            self._stats.active_connections / self._stats.unique_users
                        )

            restored = await self._restore_session(conn_info, session_id)
            conn_info.state = ConnectionState.CONNECTED

            # Start background loops if first connection
            if len(self._active_connections) == 1:
                await self._start_background_tasks()

            welcome = {
                "type": MessageType.CONNECTION_INFO,
                "data": {
                    "user_id": user_id,
                    "session_id": session_id,
                    "reconnection_token": conn_info.reconnection_token,
                    "server_time": datetime.utcnow().isoformat(),
                    "session_restored": restored,
                },
            }
            await self._send_message_safe(websocket, welcome)

            logger.info(
                "WebSocket connected | user=%s session=%s active=%d restored=%s",
                user_id, session_id, len(self._active_connections), restored
            )
            return conn_info
        except Exception as e:
            logger.error("Failed to connect WebSocket for user %s: %s", user_id, str(e), exc_info=True)
            return None

    async def disconnect(self, websocket: WebSocket, reason: str = "normal_closure") -> bool:
        async with self._connection_lock:
            if websocket not in self._active_connections:
                logger.warning("Attempted to disconnect unknown WebSocket")
                return False
            conn_info = self._active_connections[websocket]
            conn_info.state = ConnectionState.DISCONNECTING

        try:
            # Save session
            await self._save_session_data(conn_info)

            # Subscriptions cleanup
            async with self._subscription_lock:
                for topic in list(conn_info.subscriptions):
                    self._topic_subscriptions[topic].discard(websocket)
                    if not self._topic_subscriptions[topic]:
                        del self._topic_subscriptions[topic]
                if websocket in self._connection_subscriptions:
                    del self._connection_subscriptions[websocket]

            # Remove from user mappings and active
            async with self._connection_lock:
                self._user_connections[conn_info.user_id].discard(websocket)
                if not self._user_connections[conn_info.user_id]:
                    del self._user_connections[conn_info.user_id]
                if websocket in self._message_queues:
                    del self._message_queues[websocket]
                if websocket in self._active_connections:
                    del self._active_connections[websocket]
                conn_info.state = ConnectionState.DISCONNECTED

            async with self._stats_lock:
                self._stats.active_connections = len(self._active_connections)
                self._stats.unique_users = len(self._user_connections)
                self._stats.connections_dropped += 1
                if self._stats.unique_users > 0:
                    self._stats.average_connections_per_user = (
                        self._stats.active_connections / self._stats.unique_users
                    )
                async with self._subscription_lock:
                    self._stats.active_topics = len(self._topic_subscriptions)

            logger.info(
                "WebSocket disconnected | user=%s session=%s reason=%s duration=%.2fs messages=%d errors=%d remaining=%d",
                conn_info.user_id,
                conn_info.session_id,
                reason,
                (datetime.utcnow() - conn_info.connected_at).total_seconds(),
                conn_info.message_count,
                conn_info.error_count,
                len(self._active_connections),
            )

            if not self._active_connections:
                await self._stop_background_tasks()

            return True
        except Exception as e:
            logger.error("Error during disconnect cleanup for user %s: %s", conn_info.user_id, str(e), exc_info=True)
            return False

    async def subscribe_to_topic(self, websocket: WebSocket, topic: str) -> bool:
        async with self._connection_lock:
            if websocket not in self._active_connections:
                logger.warning("Subscribe: unknown WebSocket for topic=%s", topic)
                return False
            conn_info = self._active_connections[websocket]

        async with self._subscription_lock:
            if conn_info.add_subscription(topic):
                self._topic_subscriptions[topic].add(websocket)
                self._connection_subscriptions[websocket].add(topic)
                async with self._stats_lock:
                    self._stats.active_topics = len(self._topic_subscriptions)
                await self._send_message_safe(websocket, {
                    "type": MessageType.SUBSCRIPTION_CONFIRMED,
                    "data": {
                        "topic": topic,
                        "subscriber_count": len(self._topic_subscriptions[topic]),
                        "timestamp": datetime.utcnow().isoformat()
                    }
                })
                logger.debug("Subscribed | user=%s topic=%s subs=%d", conn_info.user_id, topic, len(self._topic_subscriptions[topic]))
                return True
        return False

    async def unsubscribe_from_topic(self, websocket: WebSocket, topic: str) -> bool:
        async with self._connection_lock:
            if websocket not in self._active_connections:
                return False
            conn_info = self._active_connections[websocket]

        async with self._subscription_lock:
            if conn_info.remove_subscription(topic):
                self._topic_subscriptions[topic].discard(websocket)
                if not self._topic_subscriptions[topic]:
                    del self._topic_subscriptions[topic]
                self._connection_subscriptions[websocket].discard(topic)
                async with self._stats_lock:
                    self._stats.active_topics = len(self._topic_subscriptions)
                await self._send_message_safe(websocket, {
                    "type": MessageType.SUBSCRIPTION_REMOVED,
                    "data": {"topic": topic, "timestamp": datetime.utcnow().isoformat()}
                })
                logger.debug("Unsubscribed | user=%s topic=%s", conn_info.user_id, topic)
                return True
        return False

    async def broadcast_to_topic(
        self,
        topic: str,
        message: Dict[str, Any],
        message_type: MessageType = MessageType.SENSOR_DATA,
        exclude_websocket: Optional[WebSocket] = None
    ) -> int:
        async with self._subscription_lock:
            if topic not in self._topic_subscriptions:
                logger.debug("Broadcast: no subscribers for topic=%s", topic)
                return 0
            subscribers = self._topic_subscriptions[topic].copy()

        if exclude_websocket in subscribers:
            subscribers.remove(exclude_websocket)

        full_message = {
            "type": message_type,
            "topic": topic,
            "data": message,
            "timestamp": datetime.utcnow().isoformat(),
            "message_id": str(uuid.uuid4())
        }

        tasks = [asyncio.create_task(self._send_message_safe(ws, full_message)) for ws in subscribers]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        success_count = sum(1 for r in results if r is True)
        failed = len(results) - success_count

        async with self._stats_lock:
            self._stats.messages_sent += success_count
            self._stats.messages_failed += failed

        if failed:
            logger.warning("Broadcast partial failure | topic=%s ok=%d fail=%d", topic, success_count, failed)
        else:
            logger.debug("Broadcast OK | topic=%s sent=%d", topic, success_count)

        return success_count

    async def send_to_user(
        self,
        user_id: str,
        message: Dict[str, Any],
        message_type: MessageType = MessageType.USER_NOTIFICATION
    ) -> int:
        async with self._connection_lock:
            if user_id not in self._user_connections:
                logger.debug("User send: no active connections | user=%s", user_id)
                return 0
            sockets = self._user_connections[user_id].copy()

        full_message = {
            "type": message_type,
            "recipient": user_id,
            "data": message,
            "timestamp": datetime.utcnow().isoformat(),
            "message_id": str(uuid.uuid4())
        }

        tasks = [asyncio.create_task(self._send_message_safe(ws, full_message)) for ws in sockets]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        success_count = sum(1 for r in results if r is True)
        logger.debug("User send | user=%s ok=%d", user_id, success_count)
        return success_count

    async def get_connection_statistics(self) -> ConnectionStatistics:
        async with self._stats_lock:
            self._stats.uptime_seconds = time.time() - self._initialization_time
            # Return a copy using dict() for pydantic v1 compatibility
            return ConnectionStatistics(**self._stats.dict())

    async def get_topic_subscribers(self, topic: str) -> List[Dict[str, Any]]:
        async with self._subscription_lock:
            if topic not in self._topic_subscriptions:
                return []
            sockets = self._topic_subscriptions[topic].copy()

        data: List[Dict[str, Any]] = []
        async with self._connection_lock:
            for ws in sockets:
                if ws in self._active_connections:
                    info = self._active_connections[ws]
                    data.append({
                        "user_id": info.user_id,
                        "session_id": info.session_id,
                        "connected_at": info.connected_at.isoformat(),
                        "message_count": info.message_count,
                        "is_healthy": info.is_healthy(),
                    })
        return data

    async def get_user_subscriptions(self, user_id: str) -> Set[str]:
        async with self._connection_lock:
            if user_id not in self._user_connections:
                return set()
            topics: Set[str] = set()
            for ws in self._user_connections[user_id]:
                info = self._active_connections.get(ws)
                if info:
                    topics.update(info.subscriptions)
            return topics

    async def get_all_active_topics(self) -> List[str]:
        async with self._subscription_lock:
            return list(self._topic_subscriptions.keys())

    async def handle_client_message(self, websocket: WebSocket, message_data: str) -> None:
        try:
            message = json.loads(message_data)
            action = str(message.get("action", "")).lower()

            # get conn_info once
            async with self._connection_lock:
                conn_info = self._active_connections.get(websocket)
                if not conn_info:
                    logger.warning("Message from unknown WebSocket")
                    return
                conn_info.increment_message_count()

            # Python 3.9: use if/elif branches instead of match/case
            if action == "subscribe":
                topic = message.get("topic")
                if isinstance(topic, str) and topic:
                    await self.subscribe_to_topic(websocket, topic)
                else:
                    logger.warning("Subscribe missing/invalid topic | user=%s", conn_info.user_id)

            elif action == "unsubscribe":
                topic = message.get("topic")
                if isinstance(topic, str) and topic:
                    await self.unsubscribe_from_topic(websocket, topic)
                else:
                    logger.warning("Unsubscribe missing/invalid topic | user=%s", conn_info.user_id)

            elif action == "heartbeat":
                async with self._connection_lock:
                    ci = self._active_connections.get(websocket)
                    if ci:
                        ci.update_heartbeat()
                await self._send_message_safe(websocket, {
                    "type": MessageType.HEARTBEAT,
                    "data": {"timestamp": datetime.utcnow().isoformat()}
                })

            elif action == "get_subscriptions":
                async with self._connection_lock:
                    ci = self._active_connections.get(websocket)
                    subs = list(ci.subscriptions) if ci else []
                await self._send_message_safe(websocket, {
                    "type": MessageType.USER_NOTIFICATION,
                    "data": {"subscriptions": subs, "count": len(subs)}
                })

            else:
                handler = self._message_handlers.get(action)
                if handler:
                    try:
                        await handler(websocket, message)
                    except Exception as e:
                        logger.error("Custom handler error | action=%s err=%s", action, str(e), exc_info=True)
                else:
                    logger.warning("Unknown action | action=%s user=%s", action, conn_info.user_id)

        except json.JSONDecodeError:
            logger.error("Invalid JSON from client")
            await self._send_message_safe(websocket, {
                "type": MessageType.ERROR,
                "data": {"error": "Invalid JSON format"}
            })
        except Exception as e:
            logger.error("handle_client_message error: %s", str(e), exc_info=True)

    async def register_message_handler(
        self,
        action: str,
        handler: Callable[[WebSocket, Dict[str, Any]], Awaitable[None]]
    ) -> None:
        self._message_handlers[action] = handler
        logger.info("Registered handler | action=%s", action)

    async def _send_message_safe(self, websocket: WebSocket, message: Dict[str, Any]) -> bool:
        try:
            payload = json.dumps(message, default=str, ensure_ascii=False)
            await websocket.send_text(payload)
            async with self._connection_lock:
                ci = self._active_connections.get(websocket)
                if ci:
                    ci.increment_message_count()
            return True
        except WebSocketDisconnect:
            logger.debug("WebSocketDisconnect during send")
            asyncio.create_task(self.disconnect(websocket, "websocket_disconnect"))
            return False
        except ConnectionResetError:
            logger.debug("ConnectionResetError during send")
            asyncio.create_task(self.disconnect(websocket, "connection_reset"))
            return False
        except Exception as e:
            logger.error("Send error: %s", str(e))
            async with self._connection_lock:
                ci = self._active_connections.get(websocket)
                if ci:
                    ci.increment_error_count()
                    self._message_queues[websocket].append(message)
            return False

    async def _restore_session(self, conn_info: ConnectionInfo, session_id: str) -> bool:
        async with self._session_lock:
            session = self._session_data.get(session_id)
            if not session:
                return False
            # Expire sessions based on timeout
            age = (datetime.utcnow() - session.last_activity).total_seconds()
            if age > self.session_timeout:
                # drop expired session
                del self._session_data[session_id]
                return False

            # restore
            for topic in session.subscriptions:
                conn_info.add_subscription(topic)
                async with self._subscription_lock:
                    self._topic_subscriptions[topic].add(conn_info.websocket)
                    self._connection_subscriptions[conn_info.websocket].add(topic)

            conn_info.last_activity = session.last_activity
            # Stats
            async with self._stats_lock:
                self._stats.sessions_restored += 1

            logger.info("Session restored | user=%s session=%s", conn_info.user_id, session_id)
            return True

    async def _save_session_data(self, conn_info: ConnectionInfo) -> None:
        # Save minimal session state
        async with self._session_lock:
            sd = self._session_data.get(conn_info.session_id) or SessionData(user_id=conn_info.user_id)
            sd.last_activity = conn_info.last_activity
            sd.subscriptions = set(conn_info.subscriptions)
            sd.connection_count += 1
            self._session_data[conn_info.session_id] = sd

    async def _heartbeat_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.heartbeat_interval)
                # Prepare heartbeat
                hb = {"type": MessageType.HEARTBEAT, "timestamp": datetime.utcnow().isoformat()}
                to_disconnect: List[WebSocket] = []
                async with self._connection_lock:
                    items = list(self._active_connections.items())
                for ws, ci in items:
                    ok = await self._send_message_safe(ws, hb)
                    if ok:
                        ci.update_heartbeat()
                        async with self._stats_lock:
                            self._stats.heartbeats_sent += 1
                    else:
                        to_disconnect.append(ws)
                for ws in to_disconnect:
                    await self.disconnect(ws, "heartbeat_fail")
        except asyncio.CancelledError:
            return
        except Exception as e:
            logger.error("Heartbeat loop error: %s", str(e), exc_info=True)

    async def _cleanup_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.cleanup_interval)
                now = datetime.utcnow()
                stale: List[WebSocket] = []
                async with self._connection_lock:
                    for ws, ci in self._active_connections.items():
                        if (now - ci.last_heartbeat).total_seconds() > (self.heartbeat_interval * 3):
                            stale.append(ws)
                for ws in stale:
                    await self.disconnect(ws, "stale_cleanup")
                logger.debug("Cleanup done | removed=%d", len(stale))
        except asyncio.CancelledError:
            return
        except Exception as e:
            logger.error("Cleanup loop error: %s", str(e), exc_info=True)

    async def shutdown(self) -> None:
        logger.info("Shutting down ConnectionManager...")
        await self._stop_background_tasks()
        async with self._connection_lock:
            sockets = list(self._active_connections.keys())
        for ws in sockets:
            try:
                await ws.close()
            except Exception:
                pass
            await self.disconnect(ws, "shutdown")
        logger.info("Shutdown complete")

    @asynccontextmanager
    async def connection_context(self, websocket: WebSocket, user_id: str, session_id: Optional[str] = None):
        conn = await self.connect(websocket, user_id, session_id=session_id)
        try:
            yield conn
        finally:
            if conn:
                await self.disconnect(websocket, "context_exit")
