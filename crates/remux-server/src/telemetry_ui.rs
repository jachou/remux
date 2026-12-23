//! Standalone `/telemetry` command & control console + JSON/SSE APIs.
//! Accessible on private LAN/VPN subnets without auth; blocked on public IPs.

use std::{convert::Infallible, time::Duration};

use axum::{
    Extension, Json,
    extract::{Path, Query},
    http::{HeaderMap, StatusCode},
    response::{
        Html, IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
};
use futures_util::stream::{self, StreamExt};
use remux_macros::get;
use serde::Deserialize;
use serde_json::json;

use crate::{ClientIp, telemetry_store};

fn guard_private(
    client_ip: Option<&Extension<ClientIp>>,
    headers: &HeaderMap,
) -> Result<(), Response> {
    let deny = || {
        Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "Telemetry is only accessible from private LAN/VPN networks" })),
        )
            .into_response())
    };
    // Any Cloudflare edge header means this arrived over the public internet.
    if headers.contains_key("cf-connecting-ip") || headers.contains_key("cf-ray") {
        return deny();
    }
    // Fail closed if ANY hop in X-Forwarded-For or X-Real-IP is a public IP.
    if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        for part in xff.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            if !telemetry_store::is_private_ip(part) {
                return deny();
            }
        }
    }
    if let Some(xri) = headers.get("x-real-ip").and_then(|v| v.to_str().ok()) {
        let trimmed = xri.trim();
        if !trimmed.is_empty() && !telemetry_store::is_private_ip(trimmed) {
            return deny();
        }
    }
    let ip = client_ip.map(|Extension(c)| c.0.as_str()).unwrap_or("");
    if telemetry_store::is_private_ip(ip) {
        Ok(())
    } else {
        deny()
    }
}

#[get("/telemetry")]
pub async fn telemetry_page(
    client_ip: Option<Extension<ClientIp>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = guard_private(client_ip.as_ref(), &headers) {
        return resp;
    }
    Html(TELEMETRY_HTML).into_response()
}

#[get("/telemetry/events")]
pub async fn telemetry_sse(
    client_ip: Option<Extension<ClientIp>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = guard_private(client_ip.as_ref(), &headers) {
        return resp;
    }
    let Some(rx) = telemetry_store::subscribe_sse() else {
        let empty = stream::pending::<Result<Event, Infallible>>();
        return Sse::new(empty)
            .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
            .into_response();
    };
    let stream = tokio_stream::wrappers::BroadcastStream::new(rx).filter_map(|msg| async move {
        match msg {
            Ok(data) => Some(Ok::<Event, Infallible>(Event::default().data(data))),
            Err(_) => None,
        }
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

#[get("/telemetry/api/overview")]
pub async fn telemetry_api_overview(
    client_ip: Option<Extension<ClientIp>>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = guard_private(client_ip.as_ref(), &headers) {
        return resp;
    }
    let active_sessions = telemetry_store::active_sessions_snapshot();
    let (wyzie_total, dead_rejections) = telemetry_store::upstream_counters();
    let fs_stats = crate::fast_start::stats_json();
    let wp_rooms = crate::api::watchparty::rooms_telemetry_json();
    let http_snapshot = crate::telemetry::snapshot_json();

    Json(json!({
        "activeSessions": active_sessions,
        "fastStart": fs_stats,
        "watchParty": wp_rooms,
        "server": http_snapshot,
        "upstream": {
            "wyzieCalls": wyzie_total,
            "deadStreamRejections": dead_rejections,
        },
        "cacheCapMb": crate::fast_start::FAST_START_MAX_BYTES / (1024 * 1024),
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct SessionsQuery {
    #[serde(default = "default_limit")]
    pub limit: i64,
    pub user: Option<String>,
    pub network: Option<String>,
}

fn default_limit() -> i64 {
    100
}

#[get("/telemetry/api/sessions")]
pub async fn telemetry_api_sessions(
    client_ip: Option<Extension<ClientIp>>,
    headers: HeaderMap,
    Query(q): Query<SessionsQuery>,
) -> Response {
    if let Err(resp) = guard_private(client_ip.as_ref(), &headers) {
        return resp;
    }
    let sessions =
        telemetry_store::query_sessions(q.limit, q.user.as_deref(), q.network.as_deref()).await;
    Json(json!({ "sessions": sessions })).into_response()
}

#[get("/telemetry/api/sessions/{psid}")]
pub async fn telemetry_api_session_detail(
    client_ip: Option<Extension<ClientIp>>,
    headers: HeaderMap,
    Path(psid): Path<String>,
) -> Response {
    if let Err(resp) = guard_private(client_ip.as_ref(), &headers) {
        return resp;
    }
    match telemetry_store::query_session_detail(&psid).await {
        Some((session, events)) => Json(json!({
            "session": session,
            "events": events,
        }))
        .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Session not found" })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct AnalyticsQuery {
    pub days: Option<i64>,
}

#[get("/telemetry/api/analytics")]
pub async fn telemetry_api_analytics(
    client_ip: Option<Extension<ClientIp>>,
    headers: HeaderMap,
    Query(q): Query<AnalyticsQuery>,
) -> Response {
    if let Err(resp) = guard_private(client_ip.as_ref(), &headers) {
        return resp;
    }
    let data = telemetry_store::query_analytics(q.days).await;
    Json(data).into_response()
}

const TELEMETRY_HTML: &str = r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Remux Telemetry</title>
<link rel="preconnect" href="https://fonts.googleapis.com" />
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet" />
<style>
  :root {
    --bg: #0b0c0e;
    --surface: #111317;
    --surface-2: #161920;
    --border: #20242d;
    --border-strong: #2c313d;
    --ink: #eef0f4;
    --ink-2: #9ba3b2;
    --ink-3: #646c7d;
    --green: #34d399;
    --green-dim: rgba(52, 211, 153, 0.12);
    --blue: #60a5fa;
    --blue-dim: rgba(96, 165, 250, 0.12);
    --amber: #f59e0b;
    --amber-dim: rgba(245, 158, 11, 0.12);
    --red: #f87171;
    --red-dim: rgba(248, 113, 113, 0.12);
    --sans: 'Inter', -apple-system, BlinkMacSystemFont, sans-serif;
    --mono: 'JetBrains Mono', ui-monospace, SFMono-Regular, monospace;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  html, body {
    background: var(--bg);
    color: var(--ink);
    font-family: var(--sans);
    font-size: 13px;
    line-height: 1.5;
    -webkit-font-smoothing: antialiased;
  }
  .mono { font-family: var(--mono); font-variant-numeric: tabular-nums; }
  .shell { max-width: 1380px; margin: 0 auto; padding: 0 24px 64px; }

  /* Topbar */
  header {
    position: sticky; top: 0; z-index: 20;
    background: rgba(11, 12, 14, 0.9);
    backdrop-filter: blur(8px);
    border-bottom: 1px solid var(--border);
  }
  .topbar {
    max-width: 1380px; margin: 0 auto; padding: 0 24px;
    height: 52px; display: flex; align-items: center; justify-content: space-between; gap: 16px;
  }
  .brand { display: flex; align-items: center; gap: 10px; font-weight: 600; letter-spacing: -0.01em; }
  .brand-mark { width: 8px; height: 8px; border-radius: 2px; background: var(--ink); }
  .brand-sub { color: var(--ink-3); font-weight: 400; font-size: 12px; }
  nav { display: flex; gap: 4px; }
  .tab {
    background: transparent; border: 1px solid transparent; color: var(--ink-2);
    padding: 5px 10px; border-radius: 5px; cursor: pointer; font: inherit; font-size: 12.5px; font-weight: 500;
  }
  .tab:hover { color: var(--ink); background: var(--surface); }
  .tab.active { color: var(--ink); background: var(--surface-2); border-color: var(--border); }
  .status-pill {
    display: inline-flex; align-items: center; gap: 6px;
    font-size: 11.5px; color: var(--ink-2);
    border: 1px solid var(--border); border-radius: 999px; padding: 3px 10px;
    background: var(--surface);
  }
  .dot { width: 6px; height: 6px; border-radius: 50%; background: var(--ink-3); }
  .dot.live { background: var(--green); }
  .dot.warn { background: var(--amber); }
  .dot.err { background: var(--red); }

  /* KPI Strip */
  .kpi-row {
    display: grid; grid-template-columns: repeat(6, minmax(0, 1fr));
    gap: 1px; background: var(--border);
    border: 1px solid var(--border); border-radius: 6px; overflow: hidden;
    margin: 20px 0;
  }
  @media (max-width: 980px) { .kpi-row { grid-template-columns: repeat(3, 1fr); } }
  @media (max-width: 560px) { .kpi-row { grid-template-columns: repeat(2, 1fr); } }
  .kpi { background: var(--surface); padding: 14px 16px; }
  .kpi-label { font-size: 11px; color: var(--ink-3); text-transform: uppercase; letter-spacing: 0.04em; }
  .kpi-val { font-size: 20px; font-weight: 600; margin-top: 4px; letter-spacing: -0.02em; }
  .kpi-sub { font-size: 11.5px; color: var(--ink-2); margin-top: 2px; }

  /* Sections & Panels */
  .view { display: none; }
  .view.active { display: block; }
  .section-head {
    display: flex; align-items: center; justify-content: space-between;
    margin: 22px 0 10px; gap: 12px;
  }
  .section-title { font-size: 13px; font-weight: 600; color: var(--ink); letter-spacing: -0.01em; }
  .section-meta { font-size: 11.5px; color: var(--ink-3); }
  .panel {
    background: var(--surface); border: 1px solid var(--border); border-radius: 6px; overflow: hidden;
  }

  /* Now Playing Cards */
  .now-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(340px, 1fr)); gap: 12px; }
  .np-card {
    background: var(--surface); border: 1px solid var(--border); border-radius: 6px;
    padding: 14px 16px; cursor: pointer; transition: border-color 0.12s;
  }
  .np-card:hover { border-color: var(--border-strong); }
  .np-top { display: flex; justify-content: space-between; align-items: flex-start; gap: 8px; }
  .np-title { font-weight: 600; font-size: 13.5px; color: var(--ink); }
  .np-sub { font-size: 11.5px; color: var(--ink-2); margin-top: 2px; }
  .np-bar-track { height: 3px; background: var(--border); border-radius: 2px; margin: 12px 0 8px; overflow: hidden; }
  .np-bar-fill { height: 100%; background: var(--green); }
  .np-bar-fill.paused { background: var(--amber); }
  .np-foot { display: flex; justify-content: space-between; font-size: 11.5px; color: var(--ink-2); gap: 8px; flex-wrap: wrap; }

  /* Badges */
  .badge {
    display: inline-flex; align-items: center; gap: 4px;
    font-size: 11px; font-weight: 500; padding: 1px 6px; border-radius: 4px;
    border: 1px solid var(--border); color: var(--ink-2); background: var(--surface-2);
    white-space: nowrap;
  }
  .badge.green { color: var(--green); background: var(--green-dim); border-color: rgba(52,211,153,0.25); }
  .badge.blue { color: var(--blue); background: var(--blue-dim); border-color: rgba(96,165,250,0.25); }
  .badge.amber { color: var(--amber); background: var(--amber-dim); border-color: rgba(245,158,11,0.25); }
  .badge.red { color: var(--red); background: var(--red-dim); border-color: rgba(248,113,113,0.25); }

  /* Filters */
  .filters { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
  select, .btn {
    background: var(--surface); border: 1px solid var(--border); color: var(--ink);
    padding: 5px 9px; border-radius: 5px; font: inherit; font-size: 12px; cursor: pointer;
  }
  select:hover, .btn:hover { border-color: var(--border-strong); }
  .btn.active { background: var(--surface-2); border-color: var(--ink-3); }

  /* Tables */
  .table-wrap { overflow-x: auto; }
  table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
  th {
    text-align: left; font-weight: 500; font-size: 11px; color: var(--ink-3);
    text-transform: uppercase; letter-spacing: 0.04em;
    padding: 9px 12px; border-bottom: 1px solid var(--border); background: var(--surface);
    white-space: nowrap;
  }
  td {
    padding: 9px 12px; border-bottom: 1px solid var(--border); color: var(--ink-2);
    vertical-align: middle;
  }
  tr:last-child td { border-bottom: none; }
  tbody tr.clickable { cursor: pointer; }
  tbody tr.clickable:hover td { background: var(--surface-2); color: var(--ink); }
  .td-main { color: var(--ink); font-weight: 500; max-width: 280px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .td-sub { font-size: 11px; color: var(--ink-3); }
  .num { text-align: right; }

  /* RAM Bar */
  .ram-wrap { padding: 14px 16px; border-bottom: 1px solid var(--border); }
  .ram-track { height: 6px; background: var(--border); border-radius: 3px; overflow: hidden; margin-top: 8px; }
  .ram-fill { height: 100%; background: var(--ink); transition: width 0.25s; }

  /* Grid 2-col */
  .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
  @media (max-width: 860px) { .grid-2 { grid-template-columns: 1fr; } }

  /* Drawer / Session Inspector */
  .backdrop {
    position: fixed; inset: 0; background: rgba(0, 0, 0, 0.55); z-index: 40;
    display: none;
  }
  .backdrop.open { display: block; }
  .drawer {
    position: fixed; top: 0; right: 0; bottom: 0; width: min(640px, 100vw);
    background: var(--bg); border-left: 1px solid var(--border); z-index: 50;
    display: none; flex-direction: column;
  }
  .drawer.open { display: flex; }
  .drawer-head {
    padding: 16px 20px; border-bottom: 1px solid var(--border);
    display: flex; justify-content: space-between; align-items: flex-start; gap: 12px;
  }
  .drawer-body { padding: 18px 20px; overflow-y: auto; flex: 1; }
  .meta-grid {
    display: grid; grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 10px; margin-bottom: 18px;
  }
  .meta-cell { background: var(--surface); border: 1px solid var(--border); border-radius: 5px; padding: 9px 11px; }
  .meta-k { font-size: 10.5px; color: var(--ink-3); text-transform: uppercase; letter-spacing: 0.04em; }
  .meta-v { font-size: 12.5px; color: var(--ink); margin-top: 2px; word-break: break-word; }

  /* Timeline Waterfall */
  .timeline { border-left: 1px solid var(--border-strong); margin-left: 8px; padding-left: 16px; }
  .ev { position: relative; padding-bottom: 14px; }
  .ev:last-child { padding-bottom: 0; }
  .ev-dot {
    position: absolute; left: -20px; top: 4px; width: 7px; height: 7px; border-radius: 50%;
    background: var(--ink-3); border: 1px solid var(--bg);
  }
  .ev-dot.prewarm { background: var(--blue); }
  .ev-dot.playback_info { background: var(--ink); }
  .ev-dot.fast_start_hit { background: var(--green); }
  .ev-dot.cdn_redirect { background: var(--blue); }
  .ev-dot.proxy_fallback, .ev-dot.subtitle_fetch { background: var(--amber); }
  .ev-dot.failover, .ev-dot.error { background: var(--red); }
  .ev-top { display: flex; justify-content: space-between; gap: 8px; align-items: baseline; }
  .ev-sum { color: var(--ink); font-size: 12.5px; font-weight: 500; }
  .ev-ts { font-size: 11px; color: var(--ink-3); white-space: nowrap; }
  .ev-detail {
    margin-top: 4px; font-size: 11px; color: var(--ink-3);
    background: var(--surface); border: 1px solid var(--border); border-radius: 4px;
    padding: 6px 8px; overflow-x: auto; white-space: pre-wrap; word-break: break-all;
  }
  .empty { padding: 28px 16px; text-align: center; color: var(--ink-3); font-size: 12.5px; }
</style>
</head>
<body>
<header>
  <div class="topbar">
    <div class="brand">
      <span class="brand-mark"></span>
      <span>Remux</span>
      <span class="brand-sub">/ telemetry</span>
    </div>
    <nav id="tabs">
      <button class="tab active" data-view="command">Command</button>
      <button class="tab" data-view="cache">Fast-Start</button>
      <button class="tab" data-view="watchparty">Watch Party</button>
      <button class="tab" data-view="analytics">Analytics</button>
      <button class="tab" data-view="health">Health</button>
    </nav>
    <div class="status-pill">
      <span class="dot" id="sse-dot"></span>
      <span id="sse-label" class="mono">connecting</span>
    </div>
  </div>
</header>

<main class="shell">
  <div class="kpi-row" id="kpis">
    <div class="kpi"><div class="kpi-label">Active Streams</div><div class="kpi-val mono" id="k-active">0</div><div class="kpi-sub" id="k-active-sub">idle</div></div>
    <div class="kpi"><div class="kpi-label">Fast-Start RAM</div><div class="kpi-val mono" id="k-ram">0 MB</div><div class="kpi-sub mono" id="k-ram-sub">0 / 2048 MB</div></div>
    <div class="kpi"><div class="kpi-label">PlaybackInfo p50</div><div class="kpi-val mono" id="k-pbi">-</div><div class="kpi-sub mono" id="k-pbi-sub">p95 -</div></div>
    <div class="kpi"><div class="kpi-label">RAM Served</div><div class="kpi-val mono" id="k-served">0 MB</div><div class="kpi-sub mono" id="k-hits-sub">0 hits · 0 307s</div></div>
    <div class="kpi"><div class="kpi-label">Wyzie / Dead</div><div class="kpi-val mono" id="k-upstream">0 / 0</div><div class="kpi-sub">sub calls · failovers</div></div>
    <div class="kpi"><div class="kpi-label">Uptime</div><div class="kpi-val mono" id="k-uptime">-</div><div class="kpi-sub mono" id="k-reqs">0 reqs · 0 5xx</div></div>
  </div>

  <!-- COMMAND VIEW -->
  <section class="view active" id="view-command">
    <div class="section-head">
      <div class="section-title">Now Playing</div>
      <div class="section-meta" id="np-meta">Live via SSE</div>
    </div>
    <div id="now-playing"></div>

    <div class="section-head">
      <div class="section-title">Session History</div>
      <div class="filters">
        <select id="f-user"><option value="">All users</option></select>
        <select id="f-net"><option value="">All networks</option></select>
        <button class="btn" id="btn-refresh">Refresh</button>
      </div>
    </div>
    <div class="panel table-wrap">
      <table>
        <thead>
          <tr>
            <th>Started</th>
            <th>User / Network</th>
            <th>Title &amp; Source</th>
            <th>Client</th>
            <th class="num">Play Time</th>
            <th class="num">Progress</th>
            <th class="num">PBI</th>
            <th>Delivery</th>
            <th>Status</th>
          </tr>
        </thead>
        <tbody id="sessions-body"></tbody>
      </table>
    </div>
  </section>

  <!-- FAST-START CACHE VIEW -->
  <section class="view" id="view-cache">
    <div class="section-head">
      <div class="section-title">Fast-Start RAM Buffer</div>
      <div class="section-meta mono" id="fs-summary"></div>
    </div>
    <div class="panel">
      <div class="ram-wrap">
        <div style="display:flex;justify-content:space-between;font-size:12px;">
          <span style="color:var(--ink-2)">RAM Allocation</span>
          <span class="mono" id="fs-ram-label">0 / 2048 MB</span>
        </div>
        <div class="ram-track"><div class="ram-fill" id="fs-ram-fill" style="width:0%"></div></div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Item ID</th>
              <th>Origin → CDN</th>
              <th class="num">File Size</th>
              <th class="num">Head</th>
              <th class="num">Tail</th>
              <th class="num">Resume</th>
              <th class="num">RAM</th>
              <th class="num">Age</th>
            </tr>
          </thead>
          <tbody id="cache-body"></tbody>
        </table>
      </div>
    </div>
  </section>

  <!-- WATCH PARTY VIEW -->
  <section class="view" id="view-watchparty">
    <div class="section-head">
      <div class="section-title">Watch Party Rooms</div>
      <div class="section-meta">Active &amp; recent sessions</div>
    </div>
    <div class="panel table-wrap">
      <table>
        <thead>
          <tr>
            <th>Code</th>
            <th>Title</th>
            <th>Phase / State</th>
            <th>Members &amp; Clients</th>
            <th>Pinned Stream</th>
            <th class="num">Position</th>
          </tr>
        </thead>
        <tbody id="wp-body"></tbody>
      </table>
    </div>
  </section>

  <!-- ANALYTICS VIEW -->
  <section class="view" id="view-analytics">
    <div class="section-head">
      <div class="section-title">Watch-Time Analytics</div>
      <div class="filters">
        <button class="btn active" data-days="7">7d</button>
        <button class="btn" data-days="30">30d</button>
        <button class="btn" data-days="0">All time</button>
      </div>
    </div>
    <div class="grid-2">
      <div class="panel table-wrap">
        <table>
          <thead><tr><th>User</th><th class="num">Plays</th><th class="num">Hours</th><th class="num">Avg PBI</th><th class="num">RAM / 307 / Proxy</th></tr></thead>
          <tbody id="an-users"></tbody>
        </table>
      </div>
      <div class="panel table-wrap">
        <table>
          <thead><tr><th>Network</th><th class="num">Plays</th><th class="num">Watch Time</th><th class="num">RAM Served</th></tr></thead>
          <tbody id="an-nets"></tbody>
        </table>
      </div>
      <div class="panel table-wrap">
        <table>
          <thead><tr><th>Top Titles</th><th class="num">Plays</th><th class="num">Watch Time</th></tr></thead>
          <tbody id="an-titles"></tbody>
        </table>
      </div>
      <div class="panel table-wrap">
        <table>
          <thead><tr><th>Client App</th><th class="num">Plays</th><th class="num">Watch Time</th></tr></thead>
          <tbody id="an-clients"></tbody>
        </table>
      </div>
    </div>
  </section>

  <!-- HEALTH VIEW -->
  <section class="view" id="view-health">
    <div class="section-head">
      <div class="section-title">API Latency (Top Routes by p95)</div>
      <div class="section-meta">In-process rolling window</div>
    </div>
    <div class="panel table-wrap">
      <table>
        <thead><tr><th>Route</th><th class="num">Count</th><th class="num">p50</th><th class="num">p95</th><th class="num">Max</th><th class="num">Slow</th><th class="num">5xx</th></tr></thead>
        <tbody id="health-routes"></tbody>
      </table>
    </div>
    <div class="section-head">
      <div class="section-title">Recent Slow Requests (&ge; 1000ms)</div>
    </div>
    <div class="panel table-wrap">
      <table>
        <thead><tr><th>Timestamp</th><th>Method &amp; Route</th><th class="num">Status</th><th class="num">Latency</th></tr></thead>
        <tbody id="health-slow"></tbody>
      </table>
    </div>
  </section>
</main>

<!-- SESSION INSPECTOR DRAWER -->
<div class="backdrop" id="backdrop"></div>
<aside class="drawer" id="drawer">
  <div class="drawer-head">
    <div>
      <div style="font-weight:600;font-size:14.5px;" id="d-title">Session</div>
      <div class="mono" style="font-size:11px;color:var(--ink-3);margin-top:2px;" id="d-sub"></div>
    </div>
    <button class="btn" id="d-close">Close</button>
  </div>
  <div class="drawer-body">
    <div class="meta-grid" id="d-meta"></div>
    <div class="section-head" style="margin-top:4px;">
      <div class="section-title">Correlated Session Waterfall</div>
      <div class="section-meta mono" id="d-ev-count"></div>
    </div>
    <div class="timeline" id="d-timeline"></div>
  </div>
</aside>

<script>
const $ = (id) => document.getElementById(id);
let currentDays = 7;
let openPsid = null;

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, (c) => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}
function fmtDur(secs) {
  secs = Math.max(0, Math.round(secs || 0));
  const h = Math.floor(secs / 3600), m = Math.floor((secs % 3600) / 60), s = secs % 60;
  if (h > 0) return `${h}h ${String(m).padStart(2,'0')}m`;
  if (m > 0) return `${m}m ${String(s).padStart(2,'0')}s`;
  return `${s}s`;
}
function fmtUptime(secs) {
  const d = Math.floor(secs / 86400), h = Math.floor((secs % 86400) / 3600), m = Math.floor((secs % 3600) / 60);
  if (d > 0) return `${d}d ${h}h`;
  if (h > 0) return `${h}h ${m}m`;
  return `${m}m`;
}
function fmtTime(ms) {
  if (!ms) return '-';
  const d = new Date(ms);
  return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
}
function fmtDateTime(ms) {
  if (!ms) return '-';
  const d = new Date(ms);
  return d.toLocaleDateString([], { month: 'short', day: 'numeric' }) + ' ' + d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}
function fmtBytes(b) {
  if (!b) return '0 B';
  if (b >= 1073741824) return (b / 1073741824).toFixed(2) + ' GB';
  if (b >= 1048576) return (b / 1048576).toFixed(1) + ' MB';
  return Math.round(b / 1024) + ' KB';
}
function statusBadge(st) {
  if (st === 'playing') return '<span class="badge green">playing</span>';
  if (st === 'paused') return '<span class="badge amber">paused</span>';
  if (st === 'failed') return '<span class="badge red">failed</span>';
  return `<span class="badge">${esc(st)}</span>`;
}
function deliveryBadges(s) {
  const out = [];
  const ram = (s.fsHeadHits || 0) + (s.fsTailHits || 0) + (s.fsResumeHits || 0);
  if (ram > 0) out.push(`<span class="badge green">RAM ${ram}</span>`);
  if (s.fsRedirects307 > 0) out.push(`<span class="badge blue">307 &times;${s.fsRedirects307}</span>`);
  if (s.fsProxyHits > 0) out.push(`<span class="badge amber">proxy &times;${s.fsProxyHits}</span>`);
  if (s.watchpartyHint) out.push('<span class="badge blue">WP</span>');
  if (s.failoverCount > 0 || s.errorCount > 0) out.push(`<span class="badge red">err ${s.failoverCount + s.errorCount}</span>`);
  return out.length ? out.join(' ') : '<span class="td-sub">local / direct</span>';
}

// Tabs
document.querySelectorAll('.tab').forEach((btn) => {
  btn.addEventListener('click', () => {
    document.querySelectorAll('.tab').forEach((b) => b.classList.remove('active'));
    document.querySelectorAll('.view').forEach((v) => v.classList.remove('active'));
    btn.classList.add('active');
    $('view-' + btn.dataset.view).classList.add('active');
    if (btn.dataset.view === 'analytics') loadAnalytics();
  });
});

document.querySelectorAll('[data-days]').forEach((btn) => {
  btn.addEventListener('click', () => {
    document.querySelectorAll('[data-days]').forEach((b) => b.classList.remove('active'));
    btn.classList.add('active');
    currentDays = Number(btn.dataset.days);
    loadAnalytics();
  });
});

$('btn-refresh').addEventListener('click', () => { loadOverview(); loadSessions(); });
$('f-user').addEventListener('change', loadSessions);
$('f-net').addEventListener('change', loadSessions);
$('d-close').addEventListener('click', closeDrawer);
$('backdrop').addEventListener('click', closeDrawer);

function closeDrawer() {
  openPsid = null;
  $('drawer').classList.remove('open');
  $('backdrop').classList.remove('open');
}

function fmtTitle(s) {
  const base = s.title || s.itemId || '-';
  if (s.seasonNum != null && s.episodeNum != null) {
    const se = `S${String(s.seasonNum).padStart(2, '0')}E${String(s.episodeNum).padStart(2, '0')}`;
    return s.seriesName ? `${s.seriesName} · ${se} · ${base}` : `${se} · ${base}`;
  }
  return s.seriesName ? `${s.seriesName} · ${base}` : base;
}

document.addEventListener('click', (e) => {
  const el = e.target.closest('[data-psid]');
  if (el && el.dataset.psid) openSession(el.dataset.psid);
});

async function openSession(psid) {
  openPsid = psid;
  $('drawer').classList.add('open');
  $('backdrop').classList.add('open');
  $('d-timeline').innerHTML = '<div class="empty">Loading session trace...</div>';
  const res = await fetch('/telemetry/api/sessions/' + encodeURIComponent(psid));
  if (openPsid !== psid) return;
  if (!res.ok) { $('d-timeline').innerHTML = '<div class="empty">Session not found.</div>'; return; }
  const { session: s, events } = await res.json();
  if (openPsid !== psid) return;
  $('d-title').textContent = fmtTitle(s);
  $('d-sub').textContent = `${s.username} · ${s.clientApp} · ${s.networkLabel} (${s.clientIp}) · ${s.playSessionId}`;
  $('d-meta').innerHTML = [
    ['Status', statusBadge(s.status)],
    ['Active Play Time', `<span class="mono">${fmtDur(s.activePlaySecs)}</span>`],
    ['Position', `<span class="mono">${fmtDur(s.lastPosSecs)} (${Math.round(s.percentWatched)}%)</span>`],
    ['PlaybackInfo', `<span class="mono">${s.pbiTotalMs ?? '-'}ms</span> <span class="td-sub">(d:${s.pbiDiscoveryMs ?? 0} p:${s.pbiProbeMs ?? 0} s:${s.pbiSubsMs ?? 0})</span>`],
    ['Stream', `<span class="mono">${esc(s.container || '-')} ${esc(s.videoCodec || '')}/${esc(s.audioCodec || '')}</span>`],
    ['Fast-Start', `<span class="mono">${fmtBytes(s.fsBytesRam)}</span> <span class="td-sub">H:${s.fsHeadHits} T:${s.fsTailHits} R:${s.fsResumeHits} 307:${s.fsRedirects307}</span>`],
  ].map(([k, v]) => `<div class="meta-cell"><div class="meta-k">${k}</div><div class="meta-v">${v}</div></div>`).join('');

  $('d-ev-count').textContent = `${events.length} events`;
  if (!events.length) {
    $('d-timeline').innerHTML = '<div class="empty">No correlated events recorded.</div>';
    return;
  }
  const t0 = events[0].tsMs;
  $('d-timeline').innerHTML = events.map((e) => {
    const rel = e.tsMs - t0;
    const relStr = rel < 1000 ? `+${rel}ms` : `+${(rel / 1000).toFixed(2)}s`;
    const dur = e.durationMs != null ? ` · ${e.durationMs}ms` : '';
    return `<div class="ev">
      <span class="ev-dot ${esc(e.kind)}"></span>
      <div class="ev-top">
        <span class="ev-sum">${esc(e.summary)}</span>
        <span class="ev-ts mono">${fmtTime(e.tsMs)} (${relStr}${dur})</span>
      </div>
      ${e.detailJson ? `<pre class="ev-detail mono">${esc(e.detailJson)}</pre>` : ''}
    </div>`;
  }).join('');
}

async function loadOverview() {
  const res = await fetch('/telemetry/api/overview');
  if (!res.ok) return;
  const d = await res.json();
  const active = d.activeSessions || [];
  const fs = d.fastStart || {};
  const cache = fs.cache || {};
  const fsm = fs.metrics || {};
  const srv = d.server || {};
  const pbi = (srv.playbackInfo && srv.playbackInfo.total) || {};
  const http = srv.http || {};

  $('k-active').textContent = active.length;
  $('k-active-sub').textContent = active.length ? active.map((a) => `${a.username} (${a.networkLabel})`).slice(0, 2).join(', ') : 'idle';
  const ramMb = Math.round(cache.total_ram_mb || 0);
  $('k-ram').textContent = `${ramMb} MB`;
  $('k-ram-sub').textContent = `${ramMb} / ${d.cacheCapMb || 2048} MB · ${cache.cached_items_count || 0} items`;
  $('k-pbi').textContent = pbi.count ? `${pbi.p50Ms}ms` : '-';
  $('k-pbi-sub').textContent = pbi.count ? `p95 ${pbi.p95Ms}ms · n=${pbi.count}` : 'no calls yet';
  $('k-served').textContent = `${Math.round(fsm.bytes_served_lan_mb || 0)} MB`;
  const totalHits = (fsm.hits_head || 0) + (fsm.hits_tail || 0) + (fsm.hits_resume || 0);
  $('k-hits-sub').textContent = `${totalHits} RAM hits · ${fsm.redirects_issued || 0} 307s`;
  $('k-upstream').textContent = `${d.upstream?.wyzieCalls || 0} / ${d.upstream?.deadStreamRejections || 0}`;
  $('k-uptime').textContent = fmtUptime(srv.uptimeSeconds || 0);
  $('k-reqs').textContent = `${http.totalRequests || 0} reqs · ${http.totalErrors || 0} 5xx`;

  // Now Playing
  if (!active.length) {
    $('now-playing').innerHTML = '<div class="panel empty">No active playback sessions.</div>';
  } else {
    $('now-playing').innerHTML = '<div class="now-grid">' + active.map((s) => `
      <div class="np-card" data-psid="${esc(s.playSessionId)}">
        <div class="np-top">
          <div>
            <div class="np-title">${esc(fmtTitle(s))}</div>
            <div class="np-sub">${esc(s.username)} · ${esc(s.clientApp)} · <span title="${esc(s.clientIp)}">${esc(s.networkLabel)}</span></div>
          </div>
          ${statusBadge(s.status)}
        </div>
        <div class="np-bar-track"><div class="np-bar-fill ${s.status === 'paused' ? 'paused' : ''}" style="width:${Math.min(100, s.percentWatched || 0)}%"></div></div>
        <div class="np-foot">
          <span class="mono">${fmtDur(s.lastPosSecs)} / ${s.runtimeSecs ? fmtDur(s.runtimeSecs) : '-'} · played ${fmtDur(s.activePlaySecs)}</span>
          <span>${deliveryBadges(s)}</span>
        </div>
      </div>`).join('') + '</div>';
  }

  // Fast-Start Cache table
  const pct = Math.min(100, ((cache.total_ram_mb || 0) / (d.cacheCapMb || 2048)) * 100);
  $('fs-ram-label').textContent = `${(cache.total_ram_mb || 0).toFixed(1)} / ${d.cacheCapMb || 2048} MB (${pct.toFixed(0)}%)`;
  $('fs-ram-fill').style.width = `${pct}%`;
  $('fs-summary').textContent = `prewarms ${fsm.prewarms_succeeded || 0}/${fsm.prewarms_started || 0} ok · ${fsm.prewarms_failed || 0} failed · ${fsm.misses || 0} misses`;
  const items = cache.items || [];
  $('cache-body').innerHTML = items.length ? items.map((it) => `<tr>
    <td class="mono">${esc((it.item_id || '-').slice(0, 12))}</td>
    <td class="mono">${esc(it.original_host || '-')} &rarr; ${esc(it.direct_cdn_host || '-')}</td>
    <td class="num mono">${fmtBytes(it.total_file_size_bytes)}</td>
    <td class="num mono">${fmtBytes(it.head_buffer_bytes)}</td>
    <td class="num mono">${fmtBytes(it.tail_buffer_bytes)}</td>
    <td class="num mono">${fmtBytes(it.resume_buffer_bytes)}</td>
    <td class="num mono">${(it.ram_usage_mb || 0).toFixed(1)} MB</td>
    <td class="num mono">${fmtDur(it.age_seconds)}</td>
  </tr>`).join('') : '<tr><td colspan="8" class="empty">Fast-Start cache is empty.</td></tr>';

  // Watch Party table
  const rooms = (d.watchParty && d.watchParty.rooms) || [];
  $('wp-body').innerHTML = rooms.length ? rooms.map((r) => `<tr>
    <td class="mono" style="color:var(--ink);font-weight:600;">${esc(r.code)}</td>
    <td class="td-main">${esc(r.title || 'Lobby')}</td>
    <td>${r.closed ? '<span class="badge">closed</span>' : `<span class="badge green">${esc(r.phase)} / ${esc(r.playbackState)}</span>`}</td>
    <td>${(r.members || []).map((m) => `<span class="badge ${m.isBrowser ? 'amber' : ''}">${esc(m.username)} (${esc(m.client || '?')})</span>`).join(' ')}</td>
    <td class="mono">${r.pinnedSourceId ? esc(r.pinnedSourceId.slice(0, 12)) : '-'}</td>
    <td class="num mono">${fmtDur(r.positionSecs)}</td>
  </tr>`).join('') : '<tr><td colspan="6" class="empty">No active Watch Party rooms.</td></tr>';

  // Health tables
  const routes = http.topSlowRoutes || [];
  $('health-routes').innerHTML = routes.length ? routes.map((r) => `<tr>
    <td class="mono" style="color:var(--ink)">${esc(r.route)}</td>
    <td class="num mono">${r.count}</td>
    <td class="num mono">${r.p50Ms}ms</td>
    <td class="num mono" style="color:${r.p95Ms >= 1000 ? 'var(--amber)' : 'var(--ink)'}">${r.p95Ms}ms</td>
    <td class="num mono">${r.maxMs}ms</td>
    <td class="num mono">${r.slowCount}</td>
    <td class="num mono" style="color:${r.errors ? 'var(--red)' : 'var(--ink-3)'}">${r.errors}</td>
  </tr>`).join('') : '<tr><td colspan="7" class="empty">No route data yet.</td></tr>';

  const slows = http.recentSlowRequests || [];
  $('health-slow').innerHTML = slows.length ? slows.slice().reverse().map((s) => `<tr>
    <td class="mono">${esc(s.timestamp)}</td>
    <td class="mono" style="color:var(--ink)">${esc(s.method)} ${esc(s.route)}</td>
    <td class="num mono">${s.status}</td>
    <td class="num mono" style="color:var(--amber)">${s.latencyMs}ms</td>
  </tr>`).join('') : '<tr><td colspan="4" class="empty">No slow requests recorded.</td></tr>';
}

async function loadSessions() {
  const u = $('f-user').value, n = $('f-net').value;
  const qs = new URLSearchParams({ limit: '100' });
  if (u) qs.set('user', u);
  if (n) qs.set('network', n);
  const res = await fetch('/telemetry/api/sessions?' + qs);
  if (!res.ok) return;
  const { sessions } = await res.json();

  // Merge new users/networks into filter dropdowns dynamically
  const addMissing = (sel, vals) => {
    const existing = new Set([...sel.options].map((o) => o.value));
    vals.forEach((x) => { if (!existing.has(x)) sel.add(new Option(x, x)); });
  };
  addMissing($('f-user'), [...new Set(sessions.map((s) => s.username).filter(Boolean))]);
  addMissing($('f-net'), [...new Set(sessions.map((s) => s.networkLabel).filter(Boolean))]);

  $('sessions-body').innerHTML = sessions.length ? sessions.map((s) => `<tr class="clickable" data-psid="${esc(s.playSessionId)}">
    <td class="mono">${fmtDateTime(s.startedAt)}</td>
    <td><div style="color:var(--ink);font-weight:500;">${esc(s.username)}</div><div class="td-sub" title="${esc(s.clientIp)}">${esc(s.networkLabel)} · ${esc(s.clientIp)}</div></td>
    <td><div class="td-main">${esc(fmtTitle(s))}</div><div class="td-sub">${esc(s.sourceName || '')} ${s.container ? `(${esc(s.container)} ${esc(s.videoCodec || '')})` : ''}</div></td>
    <td>${esc(s.clientApp)}</td>
    <td class="num mono">${fmtDur(s.activePlaySecs)}</td>
    <td class="num mono">${Math.round(s.percentWatched || 0)}%</td>
    <td class="num mono">${s.pbiTotalMs != null ? s.pbiTotalMs + 'ms' : '-'}</td>
    <td>${deliveryBadges(s)}</td>
    <td>${statusBadge(s.status)}</td>
  </tr>`).join('') : '<tr><td colspan="9" class="empty">No sessions recorded yet. Start playing something to see correlated traces.</td></tr>';
}

async function loadAnalytics() {
  const qs = currentDays > 0 ? `?days=${currentDays}` : '';
  const res = await fetch('/telemetry/api/analytics' + qs);
  if (!res.ok) return;
  const d = await res.json();
  $('an-users').innerHTML = (d.users || []).length ? d.users.map((u) => `<tr>
    <td style="color:var(--ink);font-weight:500;">${esc(u.username)}</td>
    <td class="num mono">${u.plays}</td>
    <td class="num mono">${u.totalPlayHours}h</td>
    <td class="num mono">${u.avgPbiMs}ms</td>
    <td class="num mono">${u.ramHits} / ${u.cdnRedirects} / ${u.proxyHits}</td>
  </tr>`).join('') : '<tr><td colspan="5" class="empty">No watch history yet.</td></tr>';

  $('an-nets').innerHTML = (d.networks || []).length ? d.networks.map((n) => `<tr>
    <td style="color:var(--ink);font-weight:500;">${esc(n.network)}</td>
    <td class="num mono">${n.plays}</td>
    <td class="num mono">${fmtDur(n.totalPlaySecs)}</td>
    <td class="num mono">${n.mbFromRam} MB</td>
  </tr>`).join('') : '<tr><td colspan="4" class="empty">No network data yet.</td></tr>';

  $('an-titles').innerHTML = (d.topTitles || []).length ? d.topTitles.map((t) => `<tr>
    <td class="td-main">${esc(t.title)}</td>
    <td class="num mono">${t.plays}</td>
    <td class="num mono">${fmtDur(t.totalPlaySecs)}</td>
  </tr>`).join('') : '<tr><td colspan="3" class="empty">No titles yet.</td></tr>';

  $('an-clients').innerHTML = (d.clients || []).length ? d.clients.map((c) => `<tr>
    <td style="color:var(--ink)">${esc(c.client)}</td>
    <td class="num mono">${c.plays}</td>
    <td class="num mono">${fmtDur(c.totalPlaySecs)}</td>
  </tr>`).join('') : '<tr><td colspan="3" class="empty">No clients yet.</td></tr>';
}

// SSE live stream (debounced so bursts of stream events trigger a single refresh)
let sseDebounce = null;
function connectSse() {
  const es = new EventSource('/telemetry/events');
  es.onopen = () => {
    $('sse-dot').className = 'dot live';
    $('sse-label').textContent = 'live (sse)';
  };
  es.onmessage = () => {
    if (sseDebounce) return;
    sseDebounce = setTimeout(() => {
      sseDebounce = null;
      loadOverview();
      loadSessions();
      if (openPsid) openSession(openPsid);
    }, 750);
  };
  es.onerror = () => {
    $('sse-dot').className = 'dot warn';
    $('sse-label').textContent = 'reconnecting';
  };
}

loadOverview();
loadSessions();
connectSse();
setInterval(loadOverview, 15000);
</script>
</body>
</html>
"##;
