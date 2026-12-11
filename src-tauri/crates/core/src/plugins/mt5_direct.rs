
use super::hub::{Hub, InternalSession};
use super::API_VERSION;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const PLUGIN_ID: &str = "mt5-direct";
const PLUGIN_VERSION: &str = "1.0.0";
const DEFAULT_WS_URL: &str = "ws://127.0.0.1:8765";
const ROW_BYTES: usize = 6 * 8; // [t, o, h, l, c, v] as f64

#[derive(Debug, Clone, Deserialize)]
struct MqlRate {
    time: i64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    tick_volume: i64,
    #[allow(dead_code)]
    spread: i32,
    real_volume: i64,
}

impl MqlRate {
    fn to_bar(&self) -> [f64; 6] {
        let vol = if self.real_volume > 0 { self.real_volume as f64 } else { self.tick_volume as f64 };
        [self.time as f64, self.open, self.high, self.low, self.close, vol]
    }
}

#[derive(Default, Clone)]
struct QuoteState {
    minute: Option<[f64; 6]>,
    day: Option<[f64; 6]>,
    prev_close: Option<f64>,
    price: Option<f64>,
}

enum PendingKind {
    Passthrough,
    SymbolInfo,
    Bars {
        ticker: String,
        resolution: String,
        from: i64,
        to: i64,
        count_back: usize,
    },
}

struct PendingRpc {
    ot_id: u64,
    created: Instant,
    kind: PendingKind,
}

#[derive(Default)]
struct Cache {
    bars: HashMap<(String, String), Vec<[f64; 6]>>,
    head_synced: HashMap<(String, String), Instant>,
    symbol_info: HashMap<String, Value>,
}

struct DirectState {
    hub: Hub,
    cache: Mutex<Cache>,
    quotes: Mutex<HashMap<String, QuoteState>>,
    subscribed: Mutex<HashSet<String>>,
    pending: Mutex<HashMap<String, PendingRpc>>,
    ws_out_tx: Mutex<Option<mpsc::UnboundedSender<String>>>,
    seq: AtomicU64,
}

impl DirectState {
    fn send_ws(&self, payload: Value) -> bool {
        let guard = self.ws_out_tx.lock().unwrap();
        if let Some(tx) = guard.as_ref() {
            tx.send(payload.to_string()).is_ok()
        } else {
            false
        }
    }
}

fn cache_dir() -> PathBuf {
    crate::data::cache_root().join("mt5_direct")
}

fn cache_path(symbol: &str, resolution: &str) -> PathBuf {
    let clean: String = symbol
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') { c } else { '_' })
        .collect();
    cache_dir().join(format!("{clean}@{resolution}.bin"))
}

async fn load_disk_bars(symbol: &str, resolution: &str) -> Vec<[f64; 6]> {
    let path = cache_path(symbol, resolution);
    let Ok(bytes) = tokio::fs::read(&path).await else {
        return Vec::new();
    };
    if bytes.len() % ROW_BYTES != 0 {
        return Vec::new();
    }
    bytes
        .chunks_exact(ROW_BYTES)
        .map(|chunk| {
            let f = |i: usize| f64::from_le_bytes(chunk[i * 8..(i + 1) * 8].try_into().unwrap());
            [f(0), f(1), f(2), f(3), f(4), f(5)]
        })
        .collect()
}

async fn save_disk_bars(symbol: &str, resolution: &str, bars: Vec<[f64; 6]>) {
    let path = cache_path(symbol, resolution);
    if let Some(parent) = path.parent() {
        let _ = tokio::fs::create_dir_all(parent).await;
    }
    let mut bytes = Vec::with_capacity(bars.len() * ROW_BYTES);
    for b in &bars {
        for v in b {
            bytes.extend_from_slice(&v.to_le_bytes());
        }
    }
    let _ = tokio::fs::write(&path, bytes).await;
}

fn merge_bars(existing: &mut Vec<[f64; 6]>, incoming: Vec<[f64; 6]>) {
    if incoming.is_empty() {
        return;
    }
    existing.extend(incoming);
    existing.sort_by(|a, b| a[0].total_cmp(&b[0]));
    // Keep the newest record for duplicate timestamps (e.g., forming bar updates)
    let mut deduped: Vec<[f64; 6]> = Vec::with_capacity(existing.len());
    for bar in existing.drain(..) {
        if let Some(last) = deduped.last_mut() {
            if last[0] == bar[0] {
                *last = bar;
                continue;
            }
        }
        deduped.push(bar);
    }
    // Cap per-series disk cache to 50,000 bars
    if deduped.len() > 50_000 {
        let drop_n = deduped.len() - 50_000;
        deduped.drain(..drop_n);
    }
    *existing = deduped;
}

fn slice_bars(bars: &[[f64; 6]], from: i64, to: i64, count_back: usize) -> Vec<[f64; 6]> {
    let start = bars.partition_point(|b| (b[0] as i64) < from);
    let end = bars.partition_point(|b| (b[0] as i64) <= to);
    if start >= end {
        return Vec::new();
    }
    let slice = &bars[start..end];
    let take_from = slice.len().saturating_sub(count_back);
    slice[take_from..].to_vec()
}

fn res_to_mt5(res: &str) -> Option<(&'static str, i64)> {
    match res {
        "1" => Some(("M1", 60)),
        "2" => Some(("M2", 120)),
        "3" => Some(("M3", 180)),
        "4" => Some(("M4", 240)),
        "5" => Some(("M5", 300)),
        "6" => Some(("M6", 360)),
        "10" => Some(("M10", 600)),
        "12" => Some(("M12", 720)),
        "15" => Some(("M15", 900)),
        "20" => Some(("M20", 1200)),
        "30" => Some(("M30", 1800)),
        "60" => Some(("H1", 3600)),
        "120" => Some(("H2", 7200)),
        "180" => Some(("H3", 10800)),
        "240" => Some(("H4", 14400)),
        "360" => Some(("H6", 21600)),
        "480" => Some(("H8", 28800)),
        "720" => Some(("H12", 43200)),
        "1D" | "D" => Some(("D1", 86400)),
        _ => None,
    }
}

pub fn spawn(hub: Hub) {
    let url = std::env::var("MT5_BRIDGE_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_WS_URL.to_string());
    let clock = std::env::var("MT5_SERVER_CLOCK")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "auto".to_string());

    let state = Arc::new(DirectState {
        hub,
        cache: Mutex::new(Cache::default()),
        quotes: Mutex::new(HashMap::new()),
        subscribed: Mutex::new(HashSet::new()),
        pending: Mutex::new(HashMap::new()),
        ws_out_tx: Mutex::new(None),
        seq: AtomicU64::new(1),
    });

    crate::rt::spawn(async move {
        let mut logged_wait = false;
        loop {
            match connect_async(&url).await {
                Ok((ws, _)) => {
                    logged_wait = false;
                    eprintln!("[mt5-direct] connected to {url}");
                    run_session(state.clone(), ws, &clock).await;
                    eprintln!("[mt5-direct] disconnected from {url}; retrying...");
                }
                Err(_) => {
                    if !logged_wait {
                        eprintln!("[mt5-direct] waiting for MT5 bridge at {url}...");
                        logged_wait = true;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
    });
}

async fn run_session(
    state: Arc<DirectState>,
    ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    clock: &str,
) {
    let (mut ws_write, mut ws_read) = ws.split();
    let (ws_out_tx, mut ws_out_rx) = mpsc::unbounded_channel::<String>();
    *state.ws_out_tx.lock().unwrap() = Some(ws_out_tx.clone());

    let _ = ws_out_tx.send(json!({ "action": "set_clock", "clock": clock }).to_string());

    // Attach to OpenTrader's Hub in memory
    let (session, mut ot_rx, mut ot_closed) =
        state.hub.attach_internal(PLUGIN_ID, PLUGIN_VERSION, API_VERSION);

    let session = Arc::new(session);
    let mut rpc_gc = tokio::time::interval(Duration::from_secs(5));

    loop {
        tokio::select! {
            _ = &mut ot_closed => break,

            _ = rpc_gc.tick() => {
                let now = Instant::now();
                let mut timed_out = Vec::new();
                {
                    let mut p = state.pending.lock().unwrap();
                    p.retain(|_, req| {
                        if now.duration_since(req.created) > Duration::from_secs(15) {
                            timed_out.push(req.ot_id);
                            false
                        } else {
                            true
                        }
                    });
                }
                for ot_id in timed_out {
                    let err = json!({
                        "jsonrpc": "2.0",
                        "id": ot_id,
                        "error": { "code": -32000, "message": "MT5 bridge timeout" }
                    }).to_string();
                    session.feed(&err);
                }
            }

            // Outgoing messages to MT5 WS bridge
            Some(line) = ws_out_rx.recv() => {
                if ws_write.send(Message::Text(line)).await.is_err() {
                    break;
                }
            }

            // Requests / notifications from OpenTrader Hub
            Some(ot_line) = ot_rx.recv() => {
                let st = state.clone();
                let sess = session.clone();
                crate::rt::spawn(async move {
                    handle_ot_message(st, sess, &ot_line).await;
                });
            }

            // Incoming messages from MT5 WS bridge
            msg = ws_read.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        let st = state.clone();
                        let sess = session.clone();
                        handle_ws_message(st, sess, text.as_str()).await;
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    Some(Ok(_)) => {}
                }
            }
        }
    }

    *state.ws_out_tx.lock().unwrap() = None;
    let mut p = state.pending.lock().unwrap();
    for (_, req) in p.drain() {
        let err = json!({
            "jsonrpc": "2.0",
            "id": req.ot_id,
            "error": { "code": -32000, "message": "MT5 bridge disconnected" }
        })
        .to_string();
        session.feed(&err);
    }
    drop(session);
}

async fn handle_ot_message(state: Arc<DirectState>, session: Arc<InternalSession>, line: &str) {
    let Ok(msg) = serde_json::from_str::<Value>(line) else { return };
    let Some(method) = msg.get("method").and_then(Value::as_str) else { return };
    let params = msg.get("params").cloned().unwrap_or(Value::Null);
    let ot_id = msg.get("id").and_then(Value::as_u64);

    match (method, ot_id) {
        ("data.subscribe", None) => {
            let mut next = HashSet::new();
            if let Some(arr) = params.get("tickers").and_then(Value::as_array) {
                for item in arr {
                    if let Some(s) = item.as_str() {
                        next.insert(s.to_string());
                    }
                }
            }
            let (to_unsub, to_sub) = {
                let mut cur = state.subscribed.lock().unwrap();
                let u: Vec<String> = cur.difference(&next).cloned().collect();
                let s: Vec<String> = next.difference(&cur).cloned().collect();
                *cur = next;
                (u, s)
            };
            for sym in to_unsub {
                state.send_ws(json!({ "action": "unsubscribe", "symbol": sym, "timeframe": "M1" }));
                state.send_ws(json!({ "action": "unsubscribe", "symbol": sym, "timeframe": "D1" }));
            }
            for sym in to_sub {
                state.send_ws(json!({ "action": "subscribe", "symbol": sym, "timeframe": "M1" }));
                state.send_ws(json!({ "action": "subscribe", "symbol": sym, "timeframe": "D1" }));
            }
        }
        ("data.search", Some(id)) => {
            let query = params.get("query").and_then(Value::as_str).unwrap_or("");
            let ws_id = state.seq.fetch_add(1, Ordering::Relaxed).to_string();
            state.pending.lock().unwrap().insert(
                ws_id.clone(),
                PendingRpc { ot_id: id, created: Instant::now(), kind: PendingKind::Passthrough },
            );
            if !state.send_ws(json!({ "action": "search", "id": ws_id, "query": query })) {
                state.pending.lock().unwrap().remove(&ws_id);
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": { "symbols": [] } }).to_string());
            }
        }
        ("data.symbolInfo", Some(id)) => {
            let Some(ticker) = params.get("ticker").and_then(Value::as_str) else {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32602, "message": "Missing ticker" } }).to_string());
                return;
            };
            if let Some(cached) = state.cache.lock().unwrap().symbol_info.get(ticker).cloned() {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": cached }).to_string());
                return;
            }
            let ws_id = state.seq.fetch_add(1, Ordering::Relaxed).to_string();
            state.pending.lock().unwrap().insert(
                ws_id.clone(),
                PendingRpc { ot_id: id, created: Instant::now(), kind: PendingKind::SymbolInfo },
            );
            if !state.send_ws(json!({ "action": "symbol_info", "id": ws_id, "symbol": ticker })) {
                state.pending.lock().unwrap().remove(&ws_id);
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32000, "message": "MT5 offline" } }).to_string());
            }
        }
        ("data.bars", Some(id)) => {



            


            let Some(ticker) = params.get("ticker").and_then(Value::as_str).map(str::to_string) else {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32602, "message": "Missing ticker" } }).to_string());
                return;
            };
            let Some(resolution) = params.get("resolution").and_then(Value::as_str).map(str::to_string) else {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32602, "message": "Missing resolution" } }).to_string());
                return;
            };
            let Some((mt5_tf, step)) = res_to_mt5(&resolution) else {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32602, "message": format!("Unsupported resolution {resolution}") } }).to_string());
                return;
            };
            let from = params.get("from").and_then(Value::as_f64).unwrap_or(0.0) as i64;
            let to = params.get("to").and_then(Value::as_f64).unwrap_or_else(crate::clock::now) as i64;
            let count_back = params.get("countBack").and_then(Value::as_u64).unwrap_or(1000).clamp(1, 5000) as usize;

            // Load from in-memory cache, or disk cache if first access
            let key = (ticker.clone(), resolution.clone());
            let has_mem = state.cache.lock().unwrap().bars.contains_key(&key);
            if !has_mem {
                let disk = load_disk_bars(&ticker, &resolution).await;
                let mut c = state.cache.lock().unwrap();
                let entry = c.bars.entry(key.clone()).or_default();
                if entry.is_empty() && !disk.is_empty() {
                    *entry = disk;
                }
            }

            let (slice, need_tail, need_head, latest_t) = {
                let c = state.cache.lock().unwrap();
                let all = c.bars.get(&key).map(Vec::as_slice).unwrap_or(&[]);
                let slice = slice_bars(all, from, to, count_back);
                let target_to = to.min(crate::clock::now() as i64);
                let need_tail = slice.len() < count_back
                    && slice.first().map_or(true, |b| (b[0] as i64) > from + step * 2);
                let head_recent = c.head_synced.get(&key).is_some_and(|t| t.elapsed() < Duration::from_secs(30));
                let need_head = !head_recent
                    && slice.last().map_or(true, |b| (b[0] as i64) < target_to - step * 2);
                // (slice, need_tail, need_head, slice.last().map(|b| b[0] as i64))



                let latest_t = slice.last().map(|b| b[0] as i64);
                (slice, need_tail, need_head, latest_t)



            };

            if !need_tail && !need_head {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": { "bars": slice } }).to_string());
                return;
            }

            let fetch_count = if need_tail {
                count_back
            } else {
                let target_to = to.min(crate::clock::now() as i64);
                let latest = latest_t.unwrap_or(from);
                let delta = ((target_to - latest).max(0) / step) + 10;
                (delta as usize).clamp(10, 5000)
            };

            let ws_id = state.seq.fetch_add(1, Ordering::Relaxed).to_string();
            state.pending.lock().unwrap().insert(
                ws_id.clone(),
                PendingRpc {
                    ot_id: id,
                    created: Instant::now(),
                    kind: PendingKind::Bars {
                        ticker: ticker.clone(),
                        resolution: resolution.clone(),
                        from,
                        to,
                        count_back,
                    },
                },
            );
            if !state.send_ws(json!({
                "action": "history",
                "id": ws_id,
                "symbol": ticker,
                "timeframe": mt5_tf,
                "to": to,
                "count": fetch_count
            })) {
                state.pending.lock().unwrap().remove(&ws_id);
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": { "bars": slice } }).to_string());
            }
        }
        (_, Some(id)) => {
            session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32601, "message": format!("Method not found: {method}") } }).to_string());
        }
        _ => {}
    }
}

async fn handle_ws_message(state: Arc<DirectState>, session: Arc<InternalSession>, text: &str) {
    let Ok(val) = serde_json::from_str::<Value>(text) else { return };
    let kind = val.get("kind").and_then(Value::as_str).unwrap_or("");

    if kind == "live" {
        handle_live(&state, &session, &val).await;
        return;
    }

    let Some(ws_id) = val.get("id").and_then(Value::as_str) else { return };
    let Some(req) = state.pending.lock().unwrap().remove(ws_id) else { return };

    if let Some(err) = val.get("error").and_then(Value::as_str) {
        let code = if err.starts_with("Unknown symbol") { -32004 } else { -32000 };
        session.feed(&json!({ "jsonrpc": "2.0", "id": req.ot_id, "error": { "code": code, "message": err } }).to_string());
        return;
    }

    match req.kind {
        PendingKind::Passthrough => {
            let symbols = val.get("symbols").cloned().unwrap_or_else(|| json!([]));
            session.feed(&json!({ "jsonrpc": "2.0", "id": req.ot_id, "result": { "symbols": symbols } }).to_string());
        }
        PendingKind::SymbolInfo => {
            let ticker = val.get("ticker").and_then(Value::as_str).unwrap_or("");
            if let Some(info) = val.get("info").cloned() {
                if !ticker.is_empty() {
                    state.cache.lock().unwrap().symbol_info.insert(ticker.to_string(), info.clone());
                }
                session.feed(&json!({ "jsonrpc": "2.0", "id": req.ot_id, "result": info }).to_string());
            } else {
                session.feed(&json!({ "jsonrpc": "2.0", "id": req.ot_id, "error": { "code": -32004, "message": "Unknown symbol" } }).to_string());
            }
        }
        PendingKind::Bars { ticker, resolution, from, to, count_back } => {
            let mut parsed = Vec::new();
            if let Some(arr) = val.get("bars").and_then(Value::as_array) {
                parsed.reserve(arr.len());
                for row in arr {
                    if let Some(a) = row.as_array() {
                        if a.len() >= 6 {
                            parsed.push([
                                a[0].as_f64().unwrap_or(0.0),
                                a[1].as_f64().unwrap_or(0.0),
                                a[2].as_f64().unwrap_or(0.0),
                                a[3].as_f64().unwrap_or(0.0),
                                a[4].as_f64().unwrap_or(0.0),
                                a[5].as_f64().unwrap_or(0.0),
                            ]);
                        }
                    }
                }
            }

            let (slice, to_save) = {
                let mut c = state.cache.lock().unwrap();
                let key = (ticker.clone(), resolution.clone());
                c.head_synced.insert(key.clone(), Instant::now());
                let entry = c.bars.entry(key).or_default();
                let changed = !parsed.is_empty();
                merge_bars(entry, parsed);
                let slice = slice_bars(entry, from, to, count_back);
                let snapshot = if changed { Some(entry.clone()) } else { None };
                (slice, snapshot)
            };

            if let Some(full) = to_save {
                tokio::spawn(save_disk_bars_owned(ticker, resolution, full));
            }
            session.feed(&json!({ "jsonrpc": "2.0", "id": req.ot_id, "result": { "bars": slice } }).to_string());
        }
    }
}

async fn save_disk_bars_owned(ticker: String, resolution: String, bars: Vec<[f64; 6]>) {
    save_disk_bars(&ticker, &resolution, bars).await;
}

async fn handle_live(state: &Arc<DirectState>, session: &Arc<InternalSession>, val: &Value) {
    let Some(symbol) = val.get("symbol").and_then(Value::as_str) else { return };
    let Some(tf) = val.get("timeframe").and_then(Value::as_str) else { return };
    let Some(rates_val) = val.get("rates") else { return };
    let Ok(rates) = serde_json::from_value::<Vec<MqlRate>>(rates_val.clone()) else { return };
    if rates.is_empty() {
        return;
    }

    // Persist newly closed M1/D1 bars into memory + disk cache
    if rates.len() >= 2 {
        let res = if tf == "D1" { "1D" } else { "1" };
        let closed: Vec<[f64; 6]> = rates[..rates.len() - 1].iter().map(MqlRate::to_bar).collect();
        let to_save = {
            let mut c = state.cache.lock().unwrap();
            let entry = c.bars.entry((symbol.to_string(), res.to_string())).or_default();
            merge_bars(entry, closed);
            entry.clone()
        };
        tokio::spawn(save_disk_bars_owned(symbol.to_string(), res.to_string(), to_save));
    }

    let last = rates.last().unwrap();
    let quote = {
        let mut quotes = state.quotes.lock().unwrap();
        let qs = quotes.entry(symbol.to_string()).or_default();
        if tf == "M1" {
            qs.minute = Some(last.to_bar());
            qs.price = Some(last.close);
        } else if tf == "D1" {
            if rates.len() >= 2 {
                qs.prev_close = Some(rates[rates.len() - 2].close);
            }
            qs.day = Some(last.to_bar());
            if qs.price.is_none() {
                qs.price = Some(last.close);
            }
        }
        let Some(price) = qs.price else { return };
        let mut obj = serde_json::Map::new();
        obj.insert("ticker".into(), json!(symbol));
        obj.insert("time".into(), json!(crate::clock::now()));
        obj.insert("price".into(), json!(price));
        if let Some(pc) = qs.prev_close {
            obj.insert("prevClose".into(), json!(pc));
        }
        if let Some(m) = qs.minute {
            obj.insert("minute".into(), json!(m));
        }
        if let Some(d) = qs.day {
            obj.insert("day".into(), json!(d));
        }
        Value::Object(obj)
    };

    session.feed(&json!({
        "jsonrpc": "2.0",
        "method": "data.quote",
        "params": quote
    }).to_string());
}