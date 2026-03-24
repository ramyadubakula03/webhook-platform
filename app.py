"""
Webhook & Event Subscription Platform
======================================
Inspired by Azure Event Grid.

Run: python app.py
Visit: http://localhost:5001
"""
import os, sys, json, threading, time
sys.path.insert(0, os.path.dirname(__file__))

from flask import Flask, request, jsonify, render_template_string
from core.broker import EventBroker

app = Flask(__name__)
broker = EventBroker(max_retries=3, retry_delay=0.5)

# ── Seed demo data ─────────────────────────────────────────────────────────────
def seed_demo():
    try:
        broker.create_topic("user-events",   "User signup, login, profile updates")
        broker.create_topic("order-events",  "Order placed, shipped, delivered, cancelled")
        broker.create_topic("system-alerts", "CPU, memory, disk threshold alerts")

        broker.subscribe("user-events",   "https://webhook.site/demo1", "Analytics Service",  ["user.signup", "user.login"])
        broker.subscribe("user-events",   "https://webhook.site/demo2", "Email Service",      ["user.signup"])
        broker.subscribe("order-events",  "https://webhook.site/demo3", "Inventory Service",  ["order.placed"])
        broker.subscribe("order-events",  "https://webhook.site/demo4", "Shipping Service",   ["order.placed", "order.shipped"])
        broker.subscribe("system-alerts", "https://webhook.site/demo5", "PagerDuty",          [])
    except Exception as e:
        print(f"Seed error (ok if already seeded): {e}")

seed_demo()

# ── HTML Dashboard ─────────────────────────────────────────────────────────────
HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Webhook Platform</title>
<link href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;600&family=Clash+Display:wght@500;700&display=swap" rel="stylesheet"/>
<style>
*{margin:0;padding:0;box-sizing:border-box}
:root{
  --bg:#f5f2eb;--surface:#fff;--surface2:#f0ece1;
  --border:#d9d4c7;--ink:#1a1a18;--muted:#8a8578;
  --accent:#d4420a;--accent2:#1a6b4a;--info:#1a4b8c;
  --font:'IBM Plex Mono',monospace;--display:'Clash Display',sans-serif;
}
body{background:var(--bg);color:var(--ink);font-family:var(--font);min-height:100vh;}
.wrap{max-width:1140px;margin:0 auto;padding:2rem;}

header{border-bottom:2px solid var(--ink);padding-bottom:1.5rem;margin-bottom:2rem;display:flex;align-items:flex-end;justify-content:space-between;}
.logo{font-family:var(--display);font-size:2.2rem;font-weight:700;letter-spacing:-1px;line-height:1;}
.logo span{color:var(--accent);}
.tagline{font-size:.7rem;color:var(--muted);letter-spacing:.12em;text-transform:uppercase;margin-top:.4rem;}
.header-stats{display:flex;gap:2rem;text-align:right;}
.hstat-val{font-family:var(--display);font-size:1.6rem;font-weight:700;line-height:1;}
.hstat-label{font-size:.65rem;color:var(--muted);text-transform:uppercase;letter-spacing:.1em;}

/* tabs */
.tabs{display:flex;gap:0;margin-bottom:2rem;border-bottom:2px solid var(--ink);}
.tab{padding:.6rem 1.4rem;font-family:var(--font);font-size:.75rem;font-weight:600;cursor:pointer;
  border:none;background:none;color:var(--muted);letter-spacing:.05em;text-transform:uppercase;
  border-bottom:3px solid transparent;margin-bottom:-2px;transition:color .15s;}
.tab.active{color:var(--ink);border-bottom-color:var(--accent);}
.tab-panel{display:none;} .tab-panel.active{display:block;}

/* grid */
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:1.5rem;margin-bottom:1.5rem;}
.grid3{display:grid;grid-template-columns:1fr 1fr 1fr;gap:1rem;margin-bottom:1.5rem;}

/* cards */
.card{background:var(--surface);border:1.5px solid var(--border);border-radius:4px;padding:1.25rem;}
.card-title{font-family:var(--display);font-size:.95rem;font-weight:700;margin-bottom:1rem;
  padding-bottom:.5rem;border-bottom:1px solid var(--border);}

/* form elements */
input,select{
  width:100%;padding:.5rem .75rem;font-family:var(--font);font-size:.75rem;
  border:1.5px solid var(--border);border-radius:3px;background:var(--bg);
  color:var(--ink);outline:none;transition:border-color .15s;margin-bottom:.6rem;
}
input:focus,select:focus{border-color:var(--ink);}
label{font-size:.68rem;color:var(--muted);text-transform:uppercase;letter-spacing:.08em;display:block;margin-bottom:.2rem;}
.btn{
  padding:.5rem 1.25rem;font-family:var(--font);font-size:.72rem;font-weight:600;
  border:1.5px solid var(--ink);border-radius:3px;cursor:pointer;
  background:var(--ink);color:var(--bg);letter-spacing:.05em;
  text-transform:uppercase;transition:opacity .15s;
}
.btn:hover{opacity:.85;}
.btn-outline{background:transparent;color:var(--ink);}
.btn-danger{background:var(--accent);border-color:var(--accent);color:#fff;}

/* topic/sub rows */
.item-row{
  display:flex;align-items:center;gap:.75rem;padding:.75rem;
  border:1px solid var(--border);border-radius:3px;margin-bottom:.5rem;
  background:var(--surface2);font-size:.75rem;
}
.item-name{font-weight:600;flex:1;}
.item-meta{color:var(--muted);font-size:.68rem;}
.badge{display:inline-block;padding:.15rem .5rem;border-radius:2px;font-size:.62rem;
  font-weight:600;text-transform:uppercase;letter-spacing:.08em;}
.badge-green{background:#d1fae5;color:#065f46;}
.badge-red{background:#fee2e2;color:#991b1b;}
.badge-blue{background:#dbeafe;color:#1e40af;}
.badge-orange{background:#ffedd5;color:#9a3412;}

/* event log */
.log-row{
  display:grid;grid-template-columns:80px 140px 1fr 80px 90px;gap:.75rem;
  padding:.6rem .75rem;border-bottom:1px solid var(--border);font-size:.7rem;align-items:center;
}
.log-header{background:var(--surface2);font-weight:600;color:var(--muted);font-size:.65rem;
  text-transform:uppercase;letter-spacing:.08em;border-radius:3px 3px 0 0;}
.log-body{max-height:400px;overflow-y:auto;border:1px solid var(--border);border-radius:0 0 3px 3px;}
.status-dot{width:8px;height:8px;border-radius:50%;display:inline-block;margin-right:4px;}
.dot-success{background:#10b981;}
.dot-failed{background:#ef4444;}

/* publish form */
.publish-section{background:var(--surface);border:1.5px solid var(--ink);border-radius:4px;padding:1.5rem;margin-bottom:1.5rem;}
.section-label{font-family:var(--display);font-size:1rem;font-weight:700;margin-bottom:1rem;}

.empty{text-align:center;padding:2.5rem;color:var(--muted);font-size:.75rem;border:1px dashed var(--border);border-radius:3px;}
.tag{display:inline-block;padding:.1rem .4rem;background:var(--surface2);border:1px solid var(--border);
  border-radius:2px;font-size:.62rem;margin:.1rem;}
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div>
      <div class="logo">Webhook<span>.</span>Platform</div>
      <div class="tagline">Event-driven pub/sub · Inspired by Azure Event Grid</div>
    </div>
    <div class="header-stats" id="header-stats">
      <div><div class="hstat-val" id="hs-topics">0</div><div class="hstat-label">Topics</div></div>
      <div><div class="hstat-val" id="hs-subs">0</div><div class="hstat-label">Subscribers</div></div>
      <div><div class="hstat-val" id="hs-events">0</div><div class="hstat-label">Events</div></div>
      <div><div class="hstat-val" id="hs-delivered">0</div><div class="hstat-label">Delivered</div></div>
    </div>
  </header>

  <div class="tabs">
    <button class="tab active" onclick="showTab('publish')">Publish Event</button>
    <button class="tab" onclick="showTab('topics')">Topics</button>
    <button class="tab" onclick="showTab('subscriptions')">Subscriptions</button>
    <button class="tab" onclick="showTab('log')">Delivery Log</button>
  </div>

  <!-- PUBLISH TAB -->
  <div class="tab-panel active" id="tab-publish">
    <div class="publish-section">
      <div class="section-label">Publish an Event</div>
      <div class="grid2">
        <div>
          <label>Topic</label>
          <select id="pub-topic"></select>
          <label>Event Type</label>
          <input type="text" id="pub-type" placeholder="e.g. user.signup, order.placed"/>
          <label>Source</label>
          <input type="text" id="pub-source" placeholder="e.g. auth-service, checkout-api" value="dashboard"/>
        </div>
        <div>
          <label>Event Data (JSON)</label>
          <textarea id="pub-data" style="width:100%;height:130px;font-family:var(--font);font-size:.72rem;
            padding:.5rem;border:1.5px solid var(--border);border-radius:3px;background:var(--bg);
            color:var(--ink);resize:none;outline:none;" placeholder='{"user_id": "123", "email": "user@example.com"}'>{}</textarea>
          <button class="btn" style="margin-top:.5rem;width:100%" onclick="publishEvent()">Publish Event →</button>
        </div>
      </div>
      <div id="pub-result" style="margin-top:.75rem;font-size:.72rem;"></div>
    </div>

    <!-- Quick publish buttons -->
    <div class="card">
      <div class="card-title">Quick Publish Templates</div>
      <div style="display:flex;flex-wrap:wrap;gap:.5rem;">
        <button class="btn btn-outline" onclick="quickPublish('user-events','user.signup',{user_id:'u001',email:'alice@example.com',plan:'pro'})">user.signup</button>
        <button class="btn btn-outline" onclick="quickPublish('user-events','user.login',{user_id:'u001',ip:'192.168.1.1'})">user.login</button>
        <button class="btn btn-outline" onclick="quickPublish('order-events','order.placed',{order_id:'ORD-001',amount:299.99,items:3})">order.placed</button>
        <button class="btn btn-outline" onclick="quickPublish('order-events','order.shipped',{order_id:'ORD-001',tracking:'TRK123'})">order.shipped</button>
        <button class="btn btn-outline" onclick="quickPublish('system-alerts','alert.cpu',{host:'server-01',cpu_pct:94,threshold:90})">alert.cpu</button>
        <button class="btn btn-outline" onclick="quickPublish('system-alerts','alert.disk',{host:'server-02',disk_pct:88,path:'/var'})">alert.disk</button>
      </div>
    </div>
  </div>

  <!-- TOPICS TAB -->
  <div class="tab-panel" id="tab-topics">
    <div class="grid2">
      <div class="card">
        <div class="card-title">Create Topic</div>
        <label>Topic Name</label>
        <input type="text" id="new-topic-name" placeholder="e.g. payment-events"/>
        <label>Description</label>
        <input type="text" id="new-topic-desc" placeholder="What events does this topic carry?"/>
        <button class="btn" onclick="createTopic()">Create Topic</button>
      </div>
      <div class="card">
        <div class="card-title">Topics</div>
        <div id="topics-list"><div class="empty">No topics yet</div></div>
      </div>
    </div>
  </div>

  <!-- SUBSCRIPTIONS TAB -->
  <div class="tab-panel" id="tab-subscriptions">
    <div class="grid2">
      <div class="card">
        <div class="card-title">Add Subscription</div>
        <label>Topic</label>
        <select id="sub-topic"></select>
        <label>Subscriber Name</label>
        <input type="text" id="sub-name" placeholder="e.g. Email Service"/>
        <label>Webhook Endpoint URL</label>
        <input type="text" id="sub-url" placeholder="https://yourservice.com/webhook"/>
        <label>Event Filter (comma-separated, blank = all)</label>
        <input type="text" id="sub-filter" placeholder="user.signup, user.login"/>
        <button class="btn" onclick="createSubscription()">Subscribe</button>
      </div>
      <div class="card">
        <div class="card-title">Active Subscriptions</div>
        <div id="subs-list"><div class="empty">No subscriptions yet</div></div>
      </div>
    </div>
  </div>

  <!-- DELIVERY LOG TAB -->
  <div class="tab-panel" id="tab-log">
    <div class="card" style="padding:0;overflow:hidden;">
      <div class="log-row log-header" style="border-bottom:1.5px solid var(--ink);">
        <span>Event ID</span><span>Type</span><span>Subscriber</span><span>Status</span><span>Attempt</span>
      </div>
      <div class="log-body" id="delivery-log">
        <div class="empty" style="border:none;">No deliveries yet — publish an event first</div>
      </div>
    </div>
  </div>
</div>

<script>
function showTab(name) {
  document.querySelectorAll('.tab-panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
  document.getElementById('tab-' + name).classList.add('active');
  event.target.classList.add('active');
  if (name === 'log') loadLog();
  if (name === 'topics') loadTopics();
  if (name === 'subscriptions') loadSubscriptions();
}

async function loadStats() {
  const r = await fetch('/api/stats'); const d = await r.json();
  document.getElementById('hs-topics').textContent = d.total_topics;
  document.getElementById('hs-subs').textContent = d.total_subscriptions;
  document.getElementById('hs-events').textContent = d.total_events;
  document.getElementById('hs-delivered').textContent = d.successful_deliveries;
}

async function loadTopics() {
  const r = await fetch('/api/topics'); const topics = await r.json();
  const sel1 = document.getElementById('pub-topic');
  const sel2 = document.getElementById('sub-topic');
  [sel1, sel2].forEach(s => { s.innerHTML = topics.map(t => `<option value="${t.name}">${t.name}</option>`).join(''); });
  const el = document.getElementById('topics-list');
  if (!topics.length) { el.innerHTML = '<div class="empty">No topics yet</div>'; return; }
  el.innerHTML = topics.map(t => `
    <div class="item-row">
      <div class="item-name">${t.name}</div>
      <div class="item-meta">${t.description}</div>
      <span class="badge badge-blue">${t.event_count} events</span>
    </div>`).join('');
}

async function loadSubscriptions() {
  const r = await fetch('/api/subscriptions'); const subs = await r.json();
  const el = document.getElementById('subs-list');
  if (!subs.length) { el.innerHTML = '<div class="empty">No subscriptions yet</div>'; return; }
  el.innerHTML = subs.map(s => `
    <div class="item-row" style="flex-direction:column;align-items:flex-start;gap:.35rem;">
      <div style="display:flex;width:100%;align-items:center;gap:.5rem;">
        <span class="item-name">${s.subscriber_name}</span>
        <span class="badge ${s.active ? 'badge-green' : 'badge-red'}">${s.active ? 'active' : 'inactive'}</span>
        <button class="btn btn-danger" style="padding:.15rem .5rem;font-size:.6rem;margin-left:auto" onclick="unsubscribe('${s.subscription_id}')">Remove</button>
      </div>
      <div class="item-meta">Topic: <b>${s.topic_name}</b> · ${s.endpoint_url}</div>
      <div style="display:flex;gap:.35rem;flex-wrap:wrap;">
        ${s.event_filter.length ? s.event_filter.map(f => `<span class="tag">${f}</span>`).join('') : '<span class="tag">all events</span>'}
        <span class="badge badge-green" style="margin-left:auto">${s.delivered} delivered</span>
        <span class="badge badge-red">${s.failed} failed</span>
      </div>
    </div>`).join('');
}

async function loadLog() {
  const r = await fetch('/api/delivery-log'); const logs = await r.json();
  const el = document.getElementById('delivery-log');
  if (!logs.length) { el.innerHTML = '<div class="empty" style="border:none;">No deliveries yet</div>'; return; }
  el.innerHTML = [...logs].reverse().map(l => `
    <div class="log-row">
      <span style="color:var(--info);font-size:.65rem;">${l.event_id}</span>
      <span>${l.event_type}</span>
      <span>${l.subscriber}</span>
      <span><span class="status-dot dot-${l.status === 'SUCCESS' ? 'success' : 'failed'}"></span>${l.status}</span>
      <span>${l.attempt}</span>
    </div>`).join('');
}

async function publishEvent() {
  const topic = document.getElementById('pub-topic').value;
  const type = document.getElementById('pub-type').value;
  const source = document.getElementById('pub-source').value;
  let data;
  try { data = JSON.parse(document.getElementById('pub-data').value); }
  catch(e) { showResult('Invalid JSON in event data', 'error'); return; }
  if (!type) { showResult('Event type is required', 'error'); return; }
  const r = await fetch('/api/events', {
    method: 'POST',
    headers: {'Content-Type':'application/json'},
    body: JSON.stringify({topic_name: topic, event_type: type, source, data})
  });
  const d = await r.json();
  showResult(`Event published! ID: ${d.event_id} → ${d.topic_name}`, 'success');
  loadStats();
}

function quickPublish(topic, type, data) {
  document.getElementById('pub-topic').value = topic;
  document.getElementById('pub-type').value = type;
  document.getElementById('pub-data').value = JSON.stringify(data, null, 2);
  publishEvent();
}

function showResult(msg, type) {
  const el = document.getElementById('pub-result');
  el.style.color = type === 'success' ? 'var(--accent2)' : 'var(--accent)';
  el.textContent = type === 'success' ? '✓ ' + msg : '✗ ' + msg;
  setTimeout(() => el.textContent = '', 4000);
}

async function createTopic() {
  const name = document.getElementById('new-topic-name').value.trim();
  const desc = document.getElementById('new-topic-desc').value.trim();
  if (!name) return;
  await fetch('/api/topics', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name,description:desc})});
  document.getElementById('new-topic-name').value = '';
  document.getElementById('new-topic-desc').value = '';
  loadTopics(); loadStats();
}

async function createSubscription() {
  const topic_name = document.getElementById('sub-topic').value;
  const subscriber_name = document.getElementById('sub-name').value.trim();
  const endpoint_url = document.getElementById('sub-url').value.trim();
  const filterRaw = document.getElementById('sub-filter').value.trim();
  const event_filter = filterRaw ? filterRaw.split(',').map(s => s.trim()).filter(Boolean) : [];
  if (!subscriber_name || !endpoint_url) return;
  await fetch('/api/subscriptions', {method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({topic_name,subscriber_name,endpoint_url,event_filter})});
  document.getElementById('sub-name').value = '';
  document.getElementById('sub-url').value = '';
  document.getElementById('sub-filter').value = '';
  loadSubscriptions(); loadStats();
}

async function unsubscribe(id) {
  await fetch('/api/subscriptions/' + id, {method:'DELETE'});
  loadSubscriptions(); loadStats();
}

// Init
loadTopics(); loadStats();
setInterval(() => { loadStats(); }, 3000);
</script>
</body>
</html>"""


# ── REST API Routes ────────────────────────────────────────────────────────────

@app.route("/")
def index():
    return render_template_string(HTML)

@app.route("/api/stats")
def stats():
    return jsonify(broker.stats())

@app.route("/api/topics", methods=["GET"])
def get_topics():
    return jsonify([t.to_dict() for t in broker.list_topics()])

@app.route("/api/topics", methods=["POST"])
def create_topic():
    data = request.json
    try:
        topic = broker.create_topic(data["name"], data.get("description", ""))
        return jsonify(topic.to_dict()), 201
    except ValueError as e:
        return jsonify({"error": str(e)}), 400

@app.route("/api/subscriptions", methods=["GET"])
def get_subscriptions():
    topic = request.args.get("topic")
    return jsonify([s.to_dict() for s in broker.list_subscriptions(topic)])

@app.route("/api/subscriptions", methods=["POST"])
def create_subscription():
    data = request.json
    try:
        sub = broker.subscribe(
            topic_name=data["topic_name"],
            endpoint_url=data["endpoint_url"],
            subscriber_name=data["subscriber_name"],
            event_filter=data.get("event_filter", []),
        )
        return jsonify(sub.to_dict()), 201
    except ValueError as e:
        return jsonify({"error": str(e)}), 400

@app.route("/api/subscriptions/<sub_id>", methods=["DELETE"])
def delete_subscription(sub_id):
    ok = broker.unsubscribe(sub_id)
    return jsonify({"success": ok})

@app.route("/api/events", methods=["POST"])
def publish_event():
    data = request.json
    try:
        event = broker.publish(
            topic_name=data["topic_name"],
            event_type=data["event_type"],
            data=data.get("data", {}),
            source=data.get("source", "api"),
        )
        return jsonify(event.to_dict()), 201
    except ValueError as e:
        return jsonify({"error": str(e)}), 400

@app.route("/api/events", methods=["GET"])
def get_events():
    return jsonify([e.to_dict() for e in broker.events[-50:]])

@app.route("/api/delivery-log", methods=["GET"])
def get_delivery_log():
    return jsonify(broker.delivery_log[-100:])

@app.route("/webhook/test", methods=["POST"])
def test_webhook():
    """Built-in test endpoint to receive webhook deliveries."""
    print(f"[WEBHOOK RECEIVED] {request.json}")
    return jsonify({"received": True}), 200


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5001))
    print(f"\n🚀 Webhook Platform running at http://localhost:{port}\n")
    app.run(host="0.0.0.0", port=port, debug=False)
