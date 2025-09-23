# websocket_manager.py - Production-ready WebSocket connection management for GLOF monitoring
"""
WebSocket Connection Manager for GLOF Early Warning System

This module provides a robust, production-ready WebSocket connection manager
with support for real-time monitoring, topic-based subscriptions, and
comprehensive connection lifecycle management.

Features:
- Thread-safe connection management
- Topic-based subscription system
- Automatic connection health monitoring
- Session restoration for reconnecting clients
- Comprehensive error handling and logging
- Statistics and monitoring
- Background task management
"""

import asyncio
import json
import logging
import time
import uuid
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set, Union

from fastapi import WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field

# Configure structured logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('websocket_manager.log', encoding='utf-8')
    ]
)

logger = logging.getLogger(__name__)


class MessageType(str, Enum):
    """Enumeration of WebSocket message types for type safety."""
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
    """Connection state enumeration."""
    CONNECTING = "connecting"
    CONNECTED = "connected"
    DISCONNECTING = "disconnecting"
    DISCONNECTED = "disconnected"
    FAILED = "failed"


@dataclass
class SessionData:
    """Data for session restoration."""
    user_id: str
    subscriptions: Set[str] = field(default_factory=set)
    last_activity: datetime = field(default_factory=datetime.utcnow)
    connection_count: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Convert session data to dictionary for serialization."""
        return {
            "user_id": self.user_id,
            "subscriptions": list(self.subscriptions),
            "last_activity": self.last_activity.isoformat(),
            "connection_count": self.connection_count,
            "metadata": self.metadata
        }


@dataclass
class ConnectionInfo:
    """Comprehensive information about a WebSocket connection."""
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
        """Add a subscription topic for this connection."""
        if topic not in self.subscriptions:
            self.subscriptions.add(topic)
            self.last_activity = datetime.utcnow()
            return True
        return False

    def remove_subscription(self, topic: str) -> bool:
        """Remove a subscription topic for this connection."""
        if topic in self.subscriptions:
            self.subscriptions.remove(topic)
            self.last_activity = datetime.utcnow()
            return True
        return False

    def update_heartbeat(self) -> None:
        """Update heartbeat and activity timestamps."""
        now = datetime.utcnow()
        self.last_heartbeat = now
        self.last_activity = now

    def increment_message_count(self) -> None:
        """Increment message count and update activity."""
        self.message_count += 1
        self.last_activity = datetime.utcnow()

    def increment_error_count(self) -> None:
        """Increment error count."""
        self.error_count += 1

    def is_healthy(self, heartbeat_timeout: int = 90) -> bool:
        """Check if connection is healthy based on recent heartbeat."""
        time_since_heartbeat = (datetime.utcnow() - self.last_heartbeat).total_seconds()
        return time_since_heartbeat < heartbeat_timeout and self.state == ConnectionState.CONNECTED


class ConnectionStatistics(BaseModel):
    """Statistics model for connection manager."""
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
    """
    Production-ready WebSocket connection manager for real-time GLOF monitoring.
    
    This class provides comprehensive WebSocket connection management with:
    - Thread-safe operations using asyncio locks
    - Topic-based subscription system
    - Automatic health monitoring and cleanup
    - Session restoration for reconnecting clients
    - Comprehensive error handling and logging
    - Statistics and performance monitoring
    
    Example Usage:
        ```python
        # Initialize manager
        manager = ConnectionManager(
            heartbeat_interval=30,
            cleanup_interval=300,
            session_timeout=3600
        )
        
        # Use in FastAPI WebSocket endpoint
        @app.websocket("/ws/{user_id}")
        async def websocket_endpoint(websocket: WebSocket, user_id: str):
            async with manager.connection_context(websocket, user_id) as conn_info:
                if conn_info:
                    try:
                        while True:
                            data = await websocket.receive_text()
                            await manager.handle_client_message(websocket, data)
                    except WebSocketDisconnect:
                        pass
        
        # Broadcast messages
        await manager.broadcast_to_topic("sensor_alerts", {
            "sensor_id": "TEMP001",
            "alert_level": "warning",
            "value": 35.2
        })
        ```
    """

    def __init__(
        self,
        heartbeat_interval: int = 30,
        cleanup_interval: int = 300,
        session_timeout: int = 3600,
        max_reconnection_attempts: int = 3,
        message_queue_size: int = 1000
    ) -> None:
        """
        Initialize the ConnectionManager.
        
        Args:
            heartbeat_interval: Seconds between heartbeat messages
            cleanup_interval: Seconds between cleanup operations
            session_timeout: Seconds before session data expires
            max_reconnection_attempts: Maximum automatic reconnection attempts
            message_queue_size: Maximum size of message queue per connection
        """
        # Core configuration
        self.heartbeat_interval = heartbeat_interval
        self.cleanup_interval = cleanup_interval
        self.session_timeout = session_timeout
        self.max_reconnection_attempts = max_reconnection_attempts
        self.message_queue_size = message_queue_size

        # Initialization time for accurate uptime calculation
        self._initialization_time = time.time()
        
        # Thread safety
        self._connection_lock = asyncio.Lock()
        self._subscription_lock = asyncio.Lock()
        self._session_lock = asyncio.Lock()
        self._stats_lock = asyncio.Lock()
        
        # Connection storage
        self._active_connections: Dict[WebSocket, ConnectionInfo] = {}
        self._user_connections: Dict[str, Set[WebSocket]] = defaultdict(set)
        self._session_data: Dict[str, SessionData] = {}
        
        # Subscription management
        self._topic_subscriptions: Dict[str, Set[WebSocket]] = defaultdict(set)
        self._connection_subscriptions: Dict[WebSocket, Set[str]] = defaultdict(set)
        
        # Message queues for handling send failures
        self._message_queues: Dict[WebSocket, deque] = defaultdict(lambda: deque(maxlen=self.message_queue_size))
        
        # Statistics
        self._stats = ConnectionStatistics()
        
        # Background tasks
        self._background_tasks: Set[asyncio.Task] = set()
        self._shutdown_event = asyncio.Event()
        
        # Callbacks for custom handling
        self._message_handlers: Dict[str, Callable[[WebSocket, Dict[str, Any]], Awaitable[None]]] = {}
        
        logger.info(
            "ConnectionManager initialized",
            extra={
                "heartbeat_interval": heartbeat_interval,
                "cleanup_interval": cleanup_interval,
                "session_timeout": session_timeout
            }
        )

    async def connect(
        self, 
        websocket: WebSocket, 
        user_id: str,
        session_id: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> Optional[ConnectionInfo]:
        """
        Accept and register a new WebSocket connection.
        
        Args:
            websocket: The WebSocket connection to accept
            user_id: Unique identifier for the user
            session_id: Optional session ID for restoration
            metadata: Optional metadata for the connection
            
        Returns:
            ConnectionInfo object if successful, None if failed
            
        Example:
            ```python
            conn_info = await manager.connect(websocket, "user123")
            if conn_info:
                logger.info(f"User connected: {conn_info.user_id}")
            ```
        """
        try:
            await websocket.accept()
            
            # Generate session ID if not provided
            if not session_id:
                session_id = str(uuid.uuid4())
            
            # Create connection info
            conn_info = ConnectionInfo(
                websocket=websocket,
                user_id=user_id,
                session_id=session_id,
                connected_at=datetime.utcnow(),
                state=ConnectionState.CONNECTING,
                metadata=metadata or {},
                reconnection_token=str(uuid.uuid4())
            )
            
            # Register connection with thread safety
            async with self._connection_lock:
                self._active_connections[websocket] = conn_info
                self._user_connections[user_id].add(websocket)
                
                # Update statistics
                async with self._stats_lock:
                    self._stats.total_connections_ever += 1
                    self._stats.active_connections = len(self._active_connections)
                    self._stats.unique_users = len(self._user_connections)
                    
                    if self._stats.unique_users > 0:
                        self._stats.average_connections_per_user = (
                            self._stats.active_connections / self._stats.unique_users
                        )

            # Attempt session restoration
            restored_session = await self._restore_session(conn_info, session_id)
            
            # Update connection state
            conn_info.state = ConnectionState.CONNECTED
            
            # Start background tasks if this is the first connection
            if len(self._active_connections) == 1:
                await self._start_background_tasks()
            
            # Send connection confirmation
            welcome_message = {
                "type": MessageType.CONNECTION_INFO,
                "data": {
                    "user_id": user_id,
                    "session_id": session_id,
                    "reconnection_token": conn_info.reconnection_token,
                    "server_time": datetime.utcnow().isoformat(),
                    "session_restored": restored_session
                }
            }
            
            await self._send_message_safe(websocket, welcome_message)
            
            logger.info(
                "WebSocket connection established",
                extra={
                    "user_id": user_id,
                    "session_id": session_id,
                    "total_active": len(self._active_connections),
                    "session_restored": restored_session
                }
            )
            
            return conn_info
            
        except Exception as e:
            logger.error(
                "Failed to establish WebSocket connection",
                extra={"user_id": user_id, "error": str(e)},
                exc_info=True
            )
            return None

    async def disconnect(self, websocket: WebSocket, reason: str = "normal_closure") -> bool:
        """
        Disconnect and clean up a WebSocket connection.
        
        Args:
            websocket: The WebSocket connection to disconnect
            reason: Reason for disconnection (for logging)
            
        Returns:
            True if disconnection was successful, False if connection wasn't found
        """
        async with self._connection_lock:
            if websocket not in self._active_connections:
                logger.warning("Attempted to disconnect unknown WebSocket")
                return False

            conn_info = self._active_connections[websocket]
            conn_info.state = ConnectionState.DISCONNECTING
            
            try:
                # Save session data for potential restoration
                await self._save_session_data(conn_info)
                
                # Remove from all subscriptions
                async with self._subscription_lock:
                    for topic in conn_info.subscriptions.copy():
                        self._topic_subscriptions[topic].discard(websocket)
                        if not self._topic_subscriptions[topic]:
                            del self._topic_subscriptions[topic]
                    
                    # Clean up subscription mappings
                    if websocket in self._connection_subscriptions:
                        del self._connection_subscriptions[websocket]
                
                # Remove from user connections
                self._user_connections[conn_info.user_id].discard(websocket)
                if not self._user_connections[conn_info.user_id]:
                    del self._user_connections[conn_info.user_id]
                
                # Clean up message queue
                if websocket in self._message_queues:
                    del self._message_queues[websocket]
                
                # Remove from active connections
                del self._active_connections[websocket]
                
                # Update connection state
                conn_info.state = ConnectionState.DISCONNECTED
                
                # Update statistics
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
                    "WebSocket connection closed",
                    extra={
                        "user_id": conn_info.user_id,
                        "session_id": conn_info.session_id,
                        "reason": reason,
                        "duration_seconds": (datetime.utcnow() - conn_info.connected_at).total_seconds(),
                        "messages_sent": conn_info.message_count,
                        "errors": conn_info.error_count,
                        "remaining_active": len(self._active_connections)
                    }
                )
                
                # Stop background tasks if no connections remain
                if not self._active_connections:
                    await self._stop_background_tasks()
                
                return True
                
            except Exception as e:
                logger.error(
                    "Error during connection cleanup",
                    extra={"user_id": conn_info.user_id, "error": str(e)},
                    exc_info=True
                )
                return False

    async def subscribe_to_topic(self, websocket: WebSocket, topic: str) -> bool:
        """
        Subscribe a WebSocket connection to a specific topic.
        
        Args:
            websocket: The WebSocket connection
            topic: The topic to subscribe to
            
        Returns:
            True if subscription was successful, False otherwise
        """
        async with self._connection_lock:
            if websocket not in self._active_connections:
                logger.warning("Attempted to subscribe unknown WebSocket to topic", extra={"topic": topic})
                return False

            conn_info = self._active_connections[websocket]
            
        async with self._subscription_lock:
            # Add to connection's subscriptions
            if conn_info.add_subscription(topic):
                # Add to global topic mapping
                self._topic_subscriptions[topic].add(websocket)
                self._connection_subscriptions[websocket].add(topic)
                
                # Update statistics
                async with self._stats_lock:
                    self._stats.active_topics = len(self._topic_subscriptions)
                
                # Send confirmation
                confirmation_message = {
                    "type": MessageType.SUBSCRIPTION_CONFIRMED,
                    "data": {
                        "topic": topic,
                        "subscriber_count": len(self._topic_subscriptions[topic]),
                        "timestamp": datetime.utcnow().isoformat()
                    }
                }
                
                await self._send_message_safe(websocket, confirmation_message)
                
                logger.debug(
                    "Topic subscription added",
                    extra={
                        "user_id": conn_info.user_id,
                        "topic": topic,
                        "subscriber_count": len(self._topic_subscriptions[topic])
                    }
                )
                
                return True
            
            return False

    async def unsubscribe_from_topic(self, websocket: WebSocket, topic: str) -> bool:
        """
        Unsubscribe a WebSocket connection from a specific topic.
        
        Args:
            websocket: The WebSocket connection
            topic: The topic to unsubscribe from
            
        Returns:
            True if unsubscription was successful, False otherwise
        """
        async with self._connection_lock:
            if websocket not in self._active_connections:
                return False
            conn_info = self._active_connections[websocket]
            
        async with self._subscription_lock:
            if conn_info.remove_subscription(topic):
                # Remove from global topic mapping
                self._topic_subscriptions[topic].discard(websocket)
                if not self._topic_subscriptions[topic]:
                    del self._topic_subscriptions[topic]
                
                self._connection_subscriptions[websocket].discard(topic)
                
                # Update statistics
                async with self._stats_lock:
                    self._stats.active_topics = len(self._topic_subscriptions)
                
                # Send confirmation
                confirmation_message = {
                    "type": MessageType.SUBSCRIPTION_REMOVED,
                    "data": {
                        "topic": topic,
                        "timestamp": datetime.utcnow().isoformat()
                    }
                }
                
                await self._send_message_safe(websocket, confirmation_message)
                
                logger.debug(
                    "Topic subscription removed",
                    extra={"user_id": conn_info.user_id, "topic": topic}
                )
                
                return True
            
            return False

    async def broadcast_to_topic(
        self,
        topic: str,
        message: Dict[str, Any],
        message_type: MessageType = MessageType.SENSOR_DATA,
        exclude_websocket: Optional[WebSocket] = None
    ) -> int:
        """
        Broadcast a message to all subscribers of a specific topic.
        
        Args:
            topic: The topic to broadcast to
            message: The message data to send
            message_type: Type of message being sent
            exclude_websocket: Optional websocket to exclude from broadcast
            
        Returns:
            Number of connections that successfully received the message
        """
        async with self._subscription_lock:
            if topic not in self._topic_subscriptions:
                logger.debug("No subscribers for topic", extra={"topic": topic})
                return 0
            
            # Get subscribers (copy to avoid modification during iteration)
            subscribers = self._topic_subscriptions[topic].copy()
            
        if exclude_websocket and exclude_websocket in subscribers:
            subscribers.remove(exclude_websocket)
        
        # Prepare message with metadata
        full_message = {
            "type": message_type,
            "topic": topic,
            "data": message,
            "timestamp": datetime.utcnow().isoformat(),
            "message_id": str(uuid.uuid4())
        }
        
        # Send to all subscribers concurrently
        send_tasks = []
        for websocket in subscribers:
            task = asyncio.create_task(self._send_message_safe(websocket, full_message))
            send_tasks.append(task)
        
        # Wait for all sends to complete
        results = await asyncio.gather(*send_tasks, return_exceptions=True)
        
        # Count successful sends
        success_count = sum(1 for result in results if result is True)
        failed_count = len(results) - success_count
        
        # Update statistics
        async with self._stats_lock:
            self._stats.messages_sent += success_count
            self._stats.messages_failed += failed_count
        
        if failed_count > 0:
            logger.warning(
                "Some broadcast messages failed",
                extra={
                    "topic": topic,
                    "total_subscribers": len(subscribers),
                    "successful": success_count,
                    "failed": failed_count
                }
            )
        else:
            logger.debug(
                "Broadcast completed successfully",
                extra={"topic": topic, "subscriber_count": success_count}
            )
        
        return success_count

    async def send_to_user(
        self,
        user_id: str,
        message: Dict[str, Any],
        message_type: MessageType = MessageType.USER_NOTIFICATION
    ) -> int:
        """
        Send a message to all connections of a specific user.
        
        Args:
            user_id: The user to send the message to
            message: The message data to send
            message_type: Type of message being sent
            
        Returns:
            Number of user connections that successfully received the message
        """
        async with self._connection_lock:
            if user_id not in self._user_connections:
                logger.debug("No active connections for user", extra={"user_id": user_id})
                return 0
            
            user_websockets = self._user_connections[user_id].copy()
        
        # Prepare message
        full_message = {
            "type": message_type,
            "recipient": user_id,
            "data": message,
            "timestamp": datetime.utcnow().isoformat(),
            "message_id": str(uuid.uuid4())
        }
        
        # Send to all user connections
        send_tasks = [
            asyncio.create_task(self._send_message_safe(websocket, full_message))
            for websocket in user_websockets
        ]
        
        results = await asyncio.gather(*send_tasks, return_exceptions=True)
        success_count = sum(1 for result in results if result is True)
        
        logger.debug(
            "User message sent",
            extra={"user_id": user_id, "connections": success_count}
        )
        
        return success_count

    async def get_connection_statistics(self) -> ConnectionStatistics:
        """
        Get comprehensive connection statistics.
        
        Returns:
            ConnectionStatistics object with current statistics
        """
        async with self._stats_lock:
            # Update uptime
            self._stats.uptime_seconds = time.time() - self._initialization_time
            
            # Return a copy of current statistics
            return ConnectionStatistics(**self._stats.model_dump())

    async def get_topic_subscribers(self, topic: str) -> List[Dict[str, Any]]:
        """
        Get list of subscribers for a specific topic.
        
        Args:
            topic: The topic to get subscribers for
            
        Returns:
            List of subscriber information dictionaries
        """
        async with self._subscription_lock:
            if topic not in self._topic_subscriptions:
                return []
            
            subscribers = []
            async with self._connection_lock:
                for websocket in self._topic_subscriptions[topic]:
                    if websocket in self._active_connections:
                        conn_info = self._active_connections[websocket]
                        subscribers.append({
                            "user_id": conn_info.user_id,
                            "session_id": conn_info.session_id,
                            "connected_at": conn_info.connected_at.isoformat(),
                            "message_count": conn_info.message_count,
                            "is_healthy": conn_info.is_healthy()
                        })
            
            return subscribers

    async def get_user_subscriptions(self, user_id: str) -> Set[str]:
        """
        Get all topics a user is subscribed to across all their connections.
        
        Args:
            user_id: The user to check subscriptions for
            
        Returns:
            Set of topics the user is subscribed to
        """
        async with self._connection_lock:
            if user_id not in self._user_connections:
                return set()
            
            all_subscriptions: Set[str] = set()
            for websocket in self._user_connections[user_id]:
                if websocket in self._active_connections:
                    conn_info = self._active_connections[websocket]
                    all_subscriptions.update(conn_info.subscriptions)
            
            return all_subscriptions

    async def get_all_active_topics(self) -> List[str]:
        """
        Get list of all currently active topics.
        
        Returns:
            List of active topic names
        """
        async with self._subscription_lock:
            return list(self._topic_subscriptions.keys())

    async def handle_client_message(self, websocket: WebSocket, message_data: str) -> None:
        """
        Handle incoming message from a client.
        
        Args:
            websocket: The WebSocket that sent the message
            message_data: The raw message data (JSON string)
        """
        try:
            message = json.loads(message_data)
            action = message.get("action", "").lower()
            
            # Update connection activity
            async with self._connection_lock:
                if websocket in self._active_connections:
                    conn_info = self._active_connections[websocket]
                    conn_info.increment_message_count()
                else:
                    logger.warning("Received message from unknown WebSocket")
                    return
            
            # Handle different message types using match statement (Python 3.10+)
            match action:
                case "subscribe":
                    topic = message.get("topic")
                    if topic:
                        await self.subscribe_to_topic(websocket, topic)
                        
                case "unsubscribe":
                    topic = message.get("topic")
                    if topic:
                        await self.unsubscribe_from_topic(websocket, topic)
                        
                case "heartbeat":
                    async with self._connection_lock:
                        if websocket in self._active_connections:
                            self._active_connections[websocket].update_heartbeat()
                    
                    # Send heartbeat response
                    await self._send_message_safe(websocket, {
                        "type": MessageType.HEARTBEAT,
                        "data": {"timestamp": datetime.utcnow().isoformat()}
                    })
                    
                case "get_subscriptions":
                    async with self._connection_lock:
                        if websocket in self._active_connections:
                            conn_info = self._active_connections[websocket]
                            subscriptions_list = list(conn_info.subscriptions)
                    
                    await self._send_message_safe(websocket, {
                        "type": MessageType.USER_NOTIFICATION,
                        "data": {
                            "subscriptions": subscriptions_list,
                            "count": len(subscriptions_list)
                        }
                    })
                    
                case _:  # Default case for custom handlers
                    if action in self._message_handlers:
                        await self._message_handlers[action](websocket, message)
                    else:
                        logger.warning(
                            "Unknown message action received",
                            extra={"action": action, "user_id": conn_info.user_id}
                        )
                        
        except json.JSONDecodeError:
            logger.error("Invalid JSON received from client")
            await self._send_message_safe(websocket, {
                "type": MessageType.ERROR,
                "data": {"error": "Invalid JSON format"}
            })
        except Exception as e:
            logger.error(f"Error handling client message: {e}", exc_info=True)

    async def register_message_handler(
        self,
        action: str,
        handler: Callable[[WebSocket, Dict[str, Any]], Awaitable[None]]
    ) -> None:
        """
        Register a custom message handler for specific actions.
        
        Args:
            action: The action name to handle
            handler: Async function to handle the message
        """
        self._message_handlers[action] = handler
        logger.info(f"Registered message handler for action: {action}")

    async def _send_message_safe(self, websocket: WebSocket, message: Dict[str, Any]) -> bool:
        """
        Safely send a message to a WebSocket with comprehensive error handling.
        
        Args:
            websocket: The WebSocket to send to
            message: The message to send
            
        Returns:
            True if message was sent successfully, False otherwise
        """
        try:
            message_str = json.dumps(message, default=str, ensure_ascii=False)
            await websocket.send_text(message_str)
            
            # Update connection info
            async with self._connection_lock:
                if websocket in self._active_connections:
                    self._active_connections[websocket].increment_message_count()
            
            return True
            
        except WebSocketDisconnect:
            logger.debug("WebSocket disconnected during message send")
            # Schedule cleanup
            asyncio.create_task(self.disconnect(websocket, "websocket_disconnect"))
            return False
            
        except ConnectionResetError:
            logger.debug("Connection reset during message send")
            asyncio.create_task(self.disconnect(websocket, "connection_reset"))
            return False
            
        except Exception as e:
            logger.error(f"Error sending WebSocket message: {e}")
            
            # Update error count
            async with self._connection_lock:
                if websocket in self._active_connections:
                    self._active_connections[websocket].increment_error_count()
            
            # Add to message queue for retry if connection is still active
            if websocket in self._active_connections:
                self._message_queues[websocket].append(message)
            
            return False

    async def _restore_session(self, conn_info: ConnectionInfo, session_id: str) -> bool:
      async with self._session_lock:
        session = self._session_data.get(session_id)
        if not session:
            return False
        
        # Restore subscriptions
        for topic in session.subscriptions:
            conn_info.add_subscription(topic)
            async with self._subscription_lock:
                self._topic_subscriptions[topic].add(conn_info.websocket)
                self._connection_subscriptions[conn_info.websocket].add(topic)
        
        # Restore metadata
        conn_info.last_activity = session.last_activity
        conn_info.connection_count = session.connection_count + 1
        
        # Update stats
        async with self._stats_lock:
            self._stats.sessions_restored += 1
        
        logger.info(f"Session restored for user {conn_info.user_id}, session_id={session_id}")
        return True
