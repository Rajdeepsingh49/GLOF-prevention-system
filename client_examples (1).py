"""
GLOF Monitoring Platform - Client Integration Examples
Examples for integrating with the GLOF API Gateway from various clients
"""

import asyncio
import json
import websockets
import requests
from typing import Dict, List, Optional
from datetime import datetime


class GLOFAPIClient:
    """Python client for GLOF API Gateway"""
    
    def __init__(self, base_url: str = "http://localhost:8000"):
        self.base_url = base_url
        self.token = None
        self.headers = {"Content-Type": "application/json"}
    
    def authenticate(self, username: str, password: str) -> bool:
        """Authenticate and store token"""
        try:
            response = requests.post(
                f"{self.base_url}/api/auth/login",
                json={"username": username, "password": password}
            )
            if response.status_code == 200:
                data = response.json()
                self.token = data["access_token"]
                self.headers["Authorization"] = f"Bearer {self.token}"
                return True
            return False
        except Exception as e:
            print(f"Authentication failed: {e}")
            return False
    
    def send_notification(self, 
                         title: str, 
                         message: str, 
                         notification_type: str = "general",
                         priority: str = "medium",
                         user_id: Optional[str] = None,
                         data: Optional[Dict] = None) -> Optional[Dict]:
        """Send a notification"""
        try:
            payload = {
                "title": title,
                "message": message,
                "notification_type": notification_type,
                "priority": priority,
                "user_id": user_id,
                "data": data
            }
            
            response = requests.post(
                f"{self.base_url}/api/notifications",
                json=payload,
                headers=self.headers
            )
            
            if response.status_code == 200:
                return response.json()
            else:
                print(f"Failed to send notification: {response.status_code}")
                return None
        except Exception as e:
            print(f"Error sending notification: {e}")
            return None
    
    def get_notifications(self, limit: int = 50) -> List[Dict]:
        """Get user's notifications"""
        try:
            response = requests.get(
                f"{self.base_url}/api/notifications?limit={limit}",
                headers=self.headers
            )
            
            if response.status_code == 200:
                return response.json()
            else:
                print(f"Failed to get notifications: {response.status_code}")
                return []
        except Exception as e:
            print(f"Error getting notifications: {e}")
            return []
    
    def acknowledge_notification(self, notification_id: str) -> bool:
        """Acknowledge a notification"""
        try:
            response = requests.post(
                f"{self.base_url}/api/notifications/{notification_id}/acknowledge",
                headers=self.headers
            )
            return response.status_code == 200
        except Exception as e:
            print(f"Error acknowledging notification: {e}")
            return False
    
    def send_glof_alert(self, 
                       lake_name: str,
                       coordinates: Dict[str, float],
                       risk_level: str = "critical",
                       affected_areas: List[str] = None,
                       estimated_arrival_time: str = None) -> Optional[Dict]:
        """Send a GLOF alert notification"""
        data = {
            "lake_name": lake_name,
            "coordinates": coordinates,
            "risk_level": risk_level,
            "affected_areas": affected_areas or [],
            "estimated_arrival_time": estimated_arrival_time
        }
        
        return self.send_notification(
            title=f"🚨 CRITICAL: GLOF Alert - {lake_name}",
            message=f"High probability glacial lake outburst flood detected at {lake_name}. "
                   f"Immediate evacuation recommended for downstream areas.",
            notification_type="glof_alert",
            priority="critical",
            data=data
        )


class GLOFWebSocketClient:
    """WebSocket client for real-time notifications"""
    
    def __init__(self, ws_url: str = "ws://localhost:8000/api/alerts/live"):
        self.ws_url = ws_url
        self.websocket = None
        self.token = None
        
    async def connect(self, token: str):
        """Connect to WebSocket with authentication token"""
        self.token = token
        url_with_token = f"{self.ws_url}?token={token}"
        
        try:
            self.websocket = await websockets.connect(url_with_token)
            print("Connected to WebSocket")
            return True
        except Exception as e:
            print(f"Failed to connect: {e}")
            return False
    
    async def listen_for_notifications(self, callback=None):
        """Listen for incoming notifications"""
        if not self.websocket:
            print("Not connected to WebSocket")
            return
        
        try:
            async for message in self.websocket:
                data = json.loads(message)
                print(f"Received: {data}")
                
                if callback:
                    await callback(data)
                else:
                    await self.default_handler(data)
                    
        except websockets.exceptions.ConnectionClosed:
            print("WebSocket connection closed")
        except Exception as e:
            print(f"Error in WebSocket listener: {e}")
    
    async def default_handler(self, message: Dict):
        """Default message handler"""
        if message.get("type") == "notification":
            notification = message["data"]
            print(f"\n🔔 NEW ALERT: {notification['title']}")
            print(f"   Message: {notification['message']}")
            print(f"   Priority: {notification['priority']}")
            print(f"   Time: {notification['created_at']}")
            
            # Auto-acknowledge critical alerts
            if notification.get("priority") == "critical":
                await self.acknowledge_notification(notification["notification_id"])
    
    async def acknowledge_notification(self, notification_id: str):
        """Acknowledge a notification via WebSocket"""
        if self.websocket:
            ack_message = {
                "type": "ack",
                "notification_id": notification_id
            }
            await self.websocket.send(json.dumps(ack_message))
            print(f"Acknowledged notification: {notification_id}")
    
    async def send_ping(self):
        """Send ping to keep connection alive"""
        if self.websocket:
            ping_message = {"type": "ping"}
            await self.websocket.send(json.dumps(ping_message))
    
    async def close(self):
        """Close WebSocket connection"""
        if self.websocket:
            await self.websocket.close()


# Example usage and integration patterns
async def example_monitoring_system():
    """Example of a complete monitoring system integration"""
    
    # Initialize clients
    api_client = GLOFAPIClient()
    ws_client = GLOFWebSocketClient()
    
    # Authenticate
    if not api_client.authenticate("monitor", "monitor123"):
        print("Authentication failed")
        return
    
    # Connect WebSocket
    if not await ws_client.connect(api_client.token):
        print("WebSocket connection failed")
        return
    
    # Custom notification handler
    async def handle_notification(message):
        if message.get("type") == "notification":
            notification = message["data"]
            
            # Handle GLOF alerts
            if notification.get("notification_type") == "glof_alert":
                print(f"\n🚨 GLOF EMERGENCY ALERT! 🚨")
                print(f"Lake: {notification.get('data', {}).get('lake_name', 'Unknown')}")
                print(f"Risk Level: {notification.get('data', {}).get('risk_level', 'Unknown')}")
                print(f"ETA: {notification.get('data', {}).get('estimated_arrival_time', 'Unknown')}")
                
                # Send to emergency response system
                await notify_emergency_services(notification)
                
                # Auto-acknowledge
                await ws_client.acknowledge_notification(notification["notification_id"])
    
    # Start listening with custom handler
    await ws_client.listen_for_notifications(handle_notification)


async def notify_emergency_services(notification):
    """Mock function to notify emergency services"""
    print("📞 Notifying emergency services...")
    # In real implementation, this would:
    # - Send SMS alerts to emergency contacts
    # - Trigger sirens and public alert systems
    # - Update evacuation route displays
    # - Log to emergency response database


def example_sensor_integration():
    """Example of integrating with sensor data"""
    
    client = GLOFAPIClient()
    
    # Authenticate as system user
    if client.authenticate("system", "system123"):
        
        # Simulate sensor readings
        sensor_data = {
            "temperature": 15.2,
            "water_level": 2.1,  # meters above normal
            "seismic_activity": 0.8,  # scale 0-10
            "pressure_reading": 1013.25,
            "timestamp": datetime.utcnow().isoformat()
        }
        
        # Check if readings indicate potential GLOF
        if (sensor_data["water_level"] > 2.0 and 
            sensor_data["seismic_activity"] > 0.5):
            
            # Send high priority alert
            client.send_notification(
                title="⚠️ Abnormal Sensor Readings Detected",
                message=f"Water level: {sensor_data['water_level']}m above normal. "
                       f"Seismic activity: {sensor_data['seismic_activity']}/10. "
                       "Monitoring systems recommend increased vigilance.",
                notification_type="system_status",
                priority="high",
                data=sensor_data
            )


def example_mobile_app_integration():
    """Example of how a mobile app would integrate"""
    
    client = GLOFAPIClient()
    
    # Mobile app login
    if client.authenticate("mobile_user", "secure_password"):
        
        # Get latest notifications for mobile display
        notifications = client.get_notifications(limit=20)
        
        # Process notifications for mobile UI
        for notif in notifications:
            print(f"Mobile Notification: {notif['title']}")
            
            # Show push notification if critical
            if notif['priority'] == 'critical':
                show_mobile_push_notification(notif)
            
            # Auto-acknowledge system notifications
            if notif['notification_type'] == 'system_status':
                client.acknowledge_notification(notif['notification_id'])


def show_mobile_push_notification(notification):
    """Mock function for mobile push notification"""
    print(f"📱 PUSH: {notification['title']}")


# JavaScript/Node.js client example
JS_CLIENT_EXAMPLE = '''
// JavaScript WebSocket client for web applications
class GLOFWebSocketClient {
    constructor(wsUrl = 'ws://localhost:8000/api/alerts/live') {
        this.wsUrl = wsUrl;
        this.websocket = null;
        this.token = null;
        this.reconnectAttempts = 0;
        this.maxReconnectAttempts = 5;
    }
    
    async connect(token) {
        this.token = token;
        const url = `${this.wsUrl}?token=${token}`;
        
        try {
            this.websocket = new WebSocket(url);
            
            this.websocket.onopen = () => {
                console.log('Connected to GLOF WebSocket');
                this.reconnectAttempts = 0;
                this.startPingInterval();
            };
            
            this.websocket.onmessage = (event) => {
                const message = JSON.parse(event.data);
                this.handleMessage(message);
            };
            
            this.websocket.onclose = () => {
                console.log('WebSocket connection closed');
                this.reconnect();
            };
            
            this.websocket.onerror = (error) => {
                console.error('WebSocket error:', error);
            };
            
        } catch (error) {
            console.error('Failed to connect:', error);
        }
    }
    
    handleMessage(message) {
        switch (message.type) {
            case 'notification':
                this.showNotification(message.data);
                break;
            case 'connected':
                console.log('Connection confirmed:', message.data);
                break;
            case 'pong':
                // Keep-alive response
                break;
        }
    }
    
    showNotification(notification) {
        // Show browser notification
        if (Notification.permission === 'granted') {
            new Notification(notification.title, {
                body: notification.message,
                icon: this.getPriorityIcon(notification.priority),
                tag: notification.notification_id
            });
        }
        
        // Show in-app notification
        this.displayInAppNotification(notification);
    }
    
    acknowledgeNotification(notificationId) {
        if (this.websocket && this.websocket.readyState === WebSocket.OPEN) {
            this.websocket.send(JSON.stringify({
                type: 'ack',
                notification_id: notificationId
            }));
        }
    }
    
    startPingInterval() {
        setInterval(() => {
            if (this.websocket && this.websocket.readyState === WebSocket.OPEN) {
                this.websocket.send(JSON.stringify({ type: 'ping' }));
            }
        }, 30000);
    }
    
    reconnect() {
        if (this.reconnectAttempts < this.maxReconnectAttempts) {
            this.reconnectAttempts++;
            console.log(`Attempting to reconnect (${this.reconnectAttempts}/${this.maxReconnectAttempts})`);
            setTimeout(() => this.connect(this.token), 5000);
        }
    }
}
'''


if __name__ == "__main__":
    # Run the complete example
    print("GLOF Monitoring System - Client Examples")
    print("=" * 50)
    
    # Example 1: Basic API usage
    print("\n1. Testing API Client...")
    client = GLOFAPIClient()
    if client.authenticate("admin", "admin123"):
        print("✅ Authentication successful")
        
        # Send test notification
        result = client.send_notification(
            "System Test",
            "Testing GLOF monitoring system integration",
            