"""
Event Broker — Core pub/sub engine
Manages topics, subscriptions, and event delivery.
Inspired by Azure Event Grid.
"""
import uuid
import time
import threading
import requests
from datetime import datetime
from typing import Dict, List, Optional, Any
from collections import defaultdict
from core.models import Event, Subscription, DeliveryStatus, Topic


class EventBroker:
    """
    Central event broker that:
    - Manages topics (named event channels)
    - Manages subscriptions (webhook endpoints + filters)
    - Delivers events to matching subscribers with retry logic
    - Tracks delivery status per event per subscriber
    """

    def __init__(self, max_retries: int = 3, retry_delay: float = 1.0):
        self.topics: Dict[str, Topic] = {}
        self.subscriptions: Dict[str, Subscription] = {}
        self.events: List[Event] = []
        self.delivery_log: List[Dict] = []
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self._lock = threading.Lock()

    # ── Topics ────────────────────────────────────────────────────────────────

    def create_topic(self, name: str, description: str = "") -> Topic:
        with self._lock:
            if name in self.topics:
                raise ValueError(f"Topic '{name}' already exists")
            topic = Topic(
                topic_id=str(uuid.uuid4())[:8],
                name=name,
                description=description,
                created_at=datetime.utcnow().isoformat()
            )
            self.topics[name] = topic
            print(f"[BROKER] Topic created: '{name}'")
            return topic

    def list_topics(self) -> List[Topic]:
        return list(self.topics.values())

    # ── Subscriptions ─────────────────────────────────────────────────────────

    def subscribe(
        self,
        topic_name: str,
        endpoint_url: str,
        subscriber_name: str,
        event_filter: Optional[List[str]] = None,
    ) -> Subscription:
        """
        Register a webhook endpoint to receive events from a topic.
        Optionally filter by event_type list.
        """
        with self._lock:
            if topic_name not in self.topics:
                raise ValueError(f"Topic '{topic_name}' does not exist")
            sub = Subscription(
                subscription_id=str(uuid.uuid4())[:8],
                topic_name=topic_name,
                endpoint_url=endpoint_url,
                subscriber_name=subscriber_name,
                event_filter=event_filter or [],
                created_at=datetime.utcnow().isoformat(),
                active=True,
                delivered=0,
                failed=0,
            )
            self.subscriptions[sub.subscription_id] = sub
            print(f"[BROKER] Subscription registered: '{subscriber_name}' → {topic_name}")
            return sub

    def unsubscribe(self, subscription_id: str) -> bool:
        with self._lock:
            if subscription_id in self.subscriptions:
                self.subscriptions[subscription_id].active = False
                print(f"[BROKER] Subscription {subscription_id} deactivated")
                return True
            return False

    def list_subscriptions(self, topic_name: Optional[str] = None) -> List[Subscription]:
        subs = list(self.subscriptions.values())
        if topic_name:
            subs = [s for s in subs if s.topic_name == topic_name]
        return subs

    # ── Event Publishing ──────────────────────────────────────────────────────

    def publish(
        self,
        topic_name: str,
        event_type: str,
        data: Dict[str, Any],
        source: str = "system",
    ) -> Event:
        """
        Publish an event to a topic.
        Delivers asynchronously to all matching subscribers.
        """
        if topic_name not in self.topics:
            raise ValueError(f"Topic '{topic_name}' does not exist")

        event = Event(
            event_id=str(uuid.uuid4())[:8],
            topic_name=topic_name,
            event_type=event_type,
            source=source,
            data=data,
            timestamp=datetime.utcnow().isoformat(),
            status="PUBLISHED",
        )

        with self._lock:
            self.events.append(event)
            self.topics[topic_name].event_count += 1

        print(f"[BROKER] Event published: {event_type} → {topic_name} (id: {event.event_id})")

        # Deliver asynchronously
        thread = threading.Thread(
            target=self._deliver_event,
            args=(event,),
            daemon=True
        )
        thread.start()
        return event

    def _deliver_event(self, event: Event):
        """Deliver event to all matching active subscribers."""
        matching_subs = [
            s for s in self.subscriptions.values()
            if s.active
            and s.topic_name == event.topic_name
            and (not s.event_filter or event.event_type in s.event_filter)
        ]

        if not matching_subs:
            print(f"[BROKER] No subscribers for event {event.event_id}")
            return

        for sub in matching_subs:
            self._deliver_to_subscriber(event, sub)

    def _deliver_to_subscriber(self, event: Event, sub: Subscription):
        """Deliver with retry logic."""
        payload = {
            "event_id": event.event_id,
            "event_type": event.event_type,
            "topic": event.topic_name,
            "source": event.source,
            "timestamp": event.timestamp,
            "data": event.data,
        }

        for attempt in range(1, self.max_retries + 2):
            try:
                response = requests.post(
                    sub.endpoint_url,
                    json=payload,
                    timeout=5,
                    headers={"X-Event-ID": event.event_id, "X-Event-Type": event.event_type}
                )
                if response.status_code < 300:
                    with self._lock:
                        sub.delivered += 1
                    self._log_delivery(event, sub, "SUCCESS", attempt, response.status_code)
                    print(f"[DELIVERY] ✅ {event.event_id} → {sub.subscriber_name} (attempt {attempt})")
                    return
                else:
                    raise Exception(f"HTTP {response.status_code}")

            except Exception as e:
                print(f"[DELIVERY] ❌ Attempt {attempt} failed for {sub.subscriber_name}: {e}")
                if attempt <= self.max_retries:
                    time.sleep(self.retry_delay * attempt)
                else:
                    with self._lock:
                        sub.failed += 1
                    self._log_delivery(event, sub, "FAILED", attempt, 0, str(e))

    def _log_delivery(self, event, sub, status, attempt, http_status, error=None):
        with self._lock:
            self.delivery_log.append({
                "event_id": event.event_id,
                "event_type": event.event_type,
                "subscriber": sub.subscriber_name,
                "endpoint": sub.endpoint_url,
                "status": status,
                "attempt": attempt,
                "http_status": http_status,
                "error": error,
                "timestamp": datetime.utcnow().isoformat(),
            })

    # ── Stats ─────────────────────────────────────────────────────────────────

    def stats(self) -> Dict:
        return {
            "total_topics": len(self.topics),
            "total_subscriptions": len([s for s in self.subscriptions.values() if s.active]),
            "total_events": len(self.events),
            "total_deliveries": len(self.delivery_log),
            "successful_deliveries": len([d for d in self.delivery_log if d["status"] == "SUCCESS"]),
            "failed_deliveries": len([d for d in self.delivery_log if d["status"] == "FAILED"]),
        }
