# Webhook & Event Subscription Platform

A production-grade pub/sub event delivery system built in Python + Flask, inspired by **Azure Event Grid**.

## Features

| Feature | Description |
|---|---|
| **Topics** | Named event channels (like Azure Event Grid topics) |
| **Subscriptions** | Webhook endpoints with optional event-type filters |
| **Event Publishing** | REST API to publish events to any topic |
| **Async Delivery** | Events delivered to subscribers in background threads |
| **Retry Logic** | Failed deliveries retried with exponential backoff |
| **Event Filtering** | Subscribers receive only matching event types |
| **Delivery Log** | Full audit log of every delivery attempt |
| **Live Dashboard** | Web UI to manage topics, subscriptions, and events |

## Project Structure

```
webhook_platform/
├── app.py              # Flask API + Web Dashboard
├── requirements.txt
├── core/
│   ├── broker.py       # Event broker (pub/sub engine)
│   └── models.py       # Data models (Topic, Subscription, Event)
```

## Quick Start

```bash
pip install flask requests
python app.py
# Visit http://localhost:5001
```

## API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/topics` | List all topics |
| POST | `/api/topics` | Create a topic |
| GET | `/api/subscriptions` | List subscriptions |
| POST | `/api/subscriptions` | Subscribe a webhook |
| DELETE | `/api/subscriptions/:id` | Unsubscribe |
| POST | `/api/events` | Publish an event |
| GET | `/api/delivery-log` | View delivery history |
| GET | `/api/stats` | Platform statistics |

## Resume Bullets

- Built an event-driven pub/sub platform in Python inspired by Azure Event Grid, supporting topic creation, webhook subscription with event-type filtering, and async delivery with retry backoff
- Implemented a multi-threaded event broker delivering webhooks to N subscribers concurrently, with per-subscriber delivery tracking and full audit logging
- Designed a REST API with Flask exposing topic management, subscription CRUD, event publishing, and delivery observability endpoints
- Built a live web dashboard for managing topics, subscribers, and monitoring event delivery status in real time

## Tech Stack
Python 3, Flask, threading, requests — No external message queue needed
Production path: Azure Event Grid, Azure Service Bus, Apache Kafka
