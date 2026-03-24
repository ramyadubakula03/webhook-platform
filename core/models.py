"""
Data models for the Webhook & Event Subscription Platform
"""
from dataclasses import dataclass, field
from typing import List, Dict, Any, Optional
from enum import Enum


class DeliveryStatus(Enum):
    PENDING = "PENDING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    RETRYING = "RETRYING"


@dataclass
class Topic:
    topic_id: str
    name: str
    description: str
    created_at: str
    event_count: int = 0

    def to_dict(self):
        return {
            "topic_id": self.topic_id,
            "name": self.name,
            "description": self.description,
            "created_at": self.created_at,
            "event_count": self.event_count,
        }


@dataclass
class Subscription:
    subscription_id: str
    topic_name: str
    endpoint_url: str
    subscriber_name: str
    event_filter: List[str]
    created_at: str
    active: bool
    delivered: int
    failed: int

    def to_dict(self):
        return {
            "subscription_id": self.subscription_id,
            "topic_name": self.topic_name,
            "endpoint_url": self.endpoint_url,
            "subscriber_name": self.subscriber_name,
            "event_filter": self.event_filter,
            "created_at": self.created_at,
            "active": self.active,
            "delivered": self.delivered,
            "failed": self.failed,
        }


@dataclass
class Event:
    event_id: str
    topic_name: str
    event_type: str
    source: str
    data: Dict[str, Any]
    timestamp: str
    status: str

    def to_dict(self):
        return {
            "event_id": self.event_id,
            "topic_name": self.topic_name,
            "event_type": self.event_type,
            "source": self.source,
            "data": self.data,
            "timestamp": self.timestamp,
            "status": self.status,
        }
