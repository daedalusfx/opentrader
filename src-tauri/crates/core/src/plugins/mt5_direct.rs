/*
 * Built-in direct MetaTrader 5 bridge ("mt5-direct"):
 *  - Offloads DST/UTC bar-time math (`BrokerClock` via chrono) from MQL5 to Linux Rust
 *  - Caches full broker symbol catalog in RAM for instant zero-MT5-roundtrip searches
 *  - Publishes "MT5 Market Watch" watchlist automatically on connect (`data.watchlists`)
 *  - Binary history frames ("GRHB") -> SQLite (WAL + WITHOUT ROWID) via spawn_blocking
 */
use super::hub::{Hub, InternalSession};
use super::API_VERSION;
use chrono::{DateTime, Datelike, NaiveDate};
use futures_util::{SinkExt, StreamExt};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex};
use tokio_tungstenite::{connect_async, tungstenite::Message};

const PLUGIN_ID: &str = "mt5-direct";
const PLUGIN_VERSION: &str = "1.4.0";
const DEFAULT_WS_URL: &str = "ws://127.0.0.1:8765";
const RPC_TIMEOUT: Duration = Duration::from_secs(15);
const ROW_BYTES: usize = 6 * 8;
const DISK_FLUSH_INTERVAL: Duration = Duration::from_secs(5);
const WS_PING_INTERVAL: Duration = Duration::from_secs(15);

// ----------------------------------------------------------------------------
// Broker clock & DST conversion (offloaded from MQL5 to native Rust)
// ----------------------------------------------------------------------------
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClockKind {
    Utc,
    Eet,
    NyClose,
    Fixed(i64),
}

#[derive(Clone, Copy, Debug)]
struct BrokerClock {
    kind: ClockKind,
    current_offset_s: i64,
}

impl Default for BrokerClock {
    fn default() -> Self {
        Self { kind: ClockKind::NyClose, current_offset_s: 7200 }
    }
}

fn sunday_of(year: i32, month: u32, n: u32) -> u32 {
    let first = NaiveDate::from_ymd_opt(year, month, 1).unwrap();
    let first_sunday = 1 + (7 - first.weekday().num_days_from_sunday()) % 7;
    if n > 0 {
        return first_sunday + 7 * (n - 1);
    }
    let next_month = if month == 12 {
        NaiveDate::from_ymd_opt(year + 1, 1, 1).unwrap()
    } else {
        NaiveDate::from_ymd_opt(year, month + 1, 1).unwrap()
    };
    let days = next_month.signed_duration_since(first).num_days() as u32;
    let mut last = first_sunday;
    while last + 7 <= days {
        last += 7;
    }
    last
}

fn eu_summer(ts_server: i64) -> bool {
    let Some(dt) = DateTime::from_timestamp(ts_server, 0) else { return false };
    let (y, m, d) = (dt.year(), dt.month(), dt.day());
    if !(3..=10).contains(&m) {
        return false;
    }
    if (4..=9).contains(&m) {
        return true;
    }
    let sun = sunday_of(y, m, 0);
    if m == 3 { d >= sun } else { d < sun }
}

fn us_summer(ts_server: i64) -> bool {
    let Some(dt) = DateTime::from_timestamp(ts_server, 0) else { return false };
    let (y, m, d) = (dt.year(), dt.month(), dt.day());
    if !(3..=11).contains(&m) {
        return false;
    }
    if (4..=10).contains(&m) {
        return true;
    }
    if m == 3 { d >= sunday_of(y, 3, 2) } else { d < sunday_of(y, 11, 1) }
}

impl BrokerClock {
    fn detect(mode: &str, server_name: &str, offset_s: i64, server_now: i64) -> Self {
        let off = ((offset_s as f64) / 1800.0).round() as i64 * 1800;
        let kind = match mode.trim().to_ascii_lowercase().as_str() {
            "utc" => ClockKind::Utc,
            "eet" => ClockKind::Eet,
            "nyclose" => ClockKind::NyClose,
            _ => {
                if off == 0 {
                    ClockKind::Utc
                } else if off == 7200 || off == 10800 {
                    if server_name.contains("MetaQuotes") {
                        ClockKind::Eet
                    } else {
                        let eu = (off == 10800) == eu_summer(server_now);
                        let us = (off == 10800) == us_summer(server_now);
                        if eu && !us { ClockKind::Eet } else { ClockKind::NyClose }
                    }
                } else {
                    ClockKind::Fixed(off)
                }
            }
        };
        Self { kind, current_offset_s: off }
    }

    fn offset_at(&self, ts_server: i64) -> i64 {
        match self.kind {
            ClockKind::Utc => 0,
            ClockKind::Eet => if eu_summer(ts_server) { 10800 } else { 7200 },
            ClockKind::NyClose => if us_summer(ts_server) { 10800 } else { 7200 },
            ClockKind::Fixed(off) => off,
        }
    }

    fn to_utc(&self, ts_server: i64) -> i64 {
        ts_server - self.offset_at(ts_server)
    }

    fn to_server(&self, ts_utc: i64) -> i64 {
        ts_utc + self.offset_at(ts_utc + self.current_offset_s)
    }

    fn zone_and_shift(&self) -> (String, i32) {
        match self.kind {
            ClockKind::Utc => ("Etc/UTC".into(), 0),
            ClockKind::Eet => ("Europe/Athens".into(), 0),
            ClockKind::NyClose => ("America/New_York".into(), 7 * 3600),
            ClockKind::Fixed(off) => {
                let h = off / 3600;
                let z = if h >= 0 { format!("Etc/GMT-{h}") } else { format!("Etc/GMT+{}", -h) };
                (z, 0)
            }
        }
    }

    fn bar_time_to_utc(&self, ts_server: i64, daily: bool) -> i64 {
        if !daily {
            return self.to_utc(ts_server);
        }
        let (_, shift) = self.zone_and_shift();
        self.to_utc(ts_server + shift as i64)
    }
}

// ----------------------------------------------------------------------------
// Data & State Types
// ----------------------------------------------------------------------------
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
    fn to_bar_with_time(&self, utc_time: i64) -> [f64; 6] {
        let vol = if self.real_volume > 0 { self.real_volume as f64 } else { self.tick_volume as f64 };
        [utc_time as f64, self.open, self.high, self.low, self.close, vol]
    }
}

#[derive(Debug, Clone, Deserialize)]
struct CatalogEntry {
    t: String,
    #[serde(default)]
    d: String,
    #[serde(default)]
    k: String,
    #[serde(default)]
    mw: u8,
}

#[derive(Default, Clone)]
struct QuoteState {
    minute: Option<[f64; 6]>,
    day: Option<[f64; 6]>,
    prev_close: Option<f64>,
    price: Option<f64>,
}

enum WsReply {
    Json(Value),
    Bars(Vec<[f64; 6]>),
}

#[derive(Default)]
struct MemMeta {
    head_synced: HashMap<(String, String), Instant>,
    symbol_info: HashMap<String, Value>,
    catalog: Vec<CatalogEntry>,
    pending_live_bars: Vec<(String, String, [f64; 6])>,
}

struct DirectState {
    hub: Hub,
    db: Arc<Mutex<Connection>>,
    clock_mode: String,
    clock: Mutex<BrokerClock>,
    meta: Mutex<MemMeta>,
    quotes: Mutex<HashMap<String, QuoteState>>,
    subscribed: Mutex<HashSet<String>>,
    pending: Mutex<HashMap<String, oneshot::Sender<Result<WsReply, String>>>>,
    ws_out_tx: Mutex<Option<mpsc::UnboundedSender<String>>>,
    history_gate: AsyncMutex<()>,
    seq: AtomicU64,
}

impl DirectState {
    fn send_ws(&self, payload: Value) -> bool {
        let guard = match self.ws_out_tx.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(tx) = guard.as_ref() {
            tx.send(payload.to_string()).is_ok()
        } else {
            false
        }
    }

    async fn ws_rpc(&self, mut payload: Value) -> Result<WsReply, String> {
        let ws_id = self.seq.fetch_add(1, Ordering::Relaxed).to_string();
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("id".to_string(), Value::String(ws_id.clone()));
        }
        let (tx, rx) = oneshot::channel();
        {
            self.pending.lock().unwrap().insert(ws_id.clone(), tx);
        }
        if !self.send_ws(payload) {
            self.pending.lock().unwrap().remove(&ws_id);
            return Err("MT5 bridge is not connected".into());
        }
        match tokio::time::timeout(RPC_TIMEOUT, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err("MT5 bridge disconnected".into()),
            Err(_) => {
                self.pending.lock().unwrap().remove(&ws_id);
                Err("MT5 bridge timeout".into())
            }
        }
    }
}

// ----------------------------------------------------------------------------
// SQLite helpers
// ----------------------------------------------------------------------------
fn db_path() -> PathBuf {
    crate::data::cache_root().join("mt5_direct").join("bars.db")
}

fn init_db() -> Result<Connection, rusqlite::Error> {
    let path = db_path();
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let conn = Connection::open(&path)?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA temp_store = MEMORY;
         PRAGMA cache_size = -16000;
         CREATE TABLE IF NOT EXISTS bars (
             symbol     TEXT NOT NULL,
             resolution TEXT NOT NULL,
             t          INTEGER NOT NULL,
             o          REAL NOT NULL,
             h          REAL NOT NULL,
             l          REAL NOT NULL,
             c          REAL NOT NULL,
             v          REAL NOT NULL,
             PRIMARY KEY (symbol, resolution, t)
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS meta (
             symbol     TEXT NOT NULL,
             resolution TEXT NOT NULL,
             floor_t    INTEGER,
             PRIMARY KEY (symbol, resolution)
         ) WITHOUT ROWID;",
    )?;
    eprintln!("[mt5-direct] SQLite cache ready at {}", path.display());
    Ok(conn)
}

fn db_query_sync(
    db: &Mutex<Connection>,
    symbol: &str,
    resolution: &str,
    from: i64,
    to: i64,
    count_back: usize,
) -> (Vec<[f64; 6]>, Option<i64>) {
    let conn = db.lock().unwrap();
    let floor_t: Option<i64> = conn
        .query_row(
            "SELECT floor_t FROM meta WHERE symbol = ?1 AND resolution = ?2",
            params![symbol, resolution],
            |row| row.get(0),
        )
        .optional()
        .ok()
        .flatten();

    let mut out = Vec::new();
    if let Ok(mut stmt) = conn.prepare_cached(
        "SELECT t, o, h, l, c, v FROM bars
         WHERE symbol = ?1 AND resolution = ?2 AND t >= ?3 AND t <= ?4
         ORDER BY t DESC LIMIT ?5",
    ) {
        if let Ok(rows) = stmt.query_map(
            params![symbol, resolution, from, to, count_back as i64],
            |row| {
                Ok([
                    row.get::<_, i64>(0)? as f64,
                    row.get::<_, f64>(1)?,
                    row.get::<_, f64>(2)?,
                    row.get::<_, f64>(3)?,
                    row.get::<_, f64>(4)?,
                    row.get::<_, f64>(5)?,
                ])
            },
        ) {
            for r in rows.flatten() {
                out.push(r);
            }
        }
    }
    out.reverse();
    (out, floor_t)
}

fn db_upsert_series_sync(
    db: &Mutex<Connection>,
    symbol: &str,
    resolution: &str,
    bars: &[[f64; 6]],
    floor_t: Option<i64>,
) {
    if bars.is_empty() && floor_t.is_none() {
        return;
    }
    let mut conn = db.lock().unwrap();
    let Ok(tx) = conn.transaction() else { return };
    if !bars.is_empty() {
        if let Ok(mut stmt) = tx.prepare_cached(
            "INSERT OR REPLACE INTO bars (symbol, resolution, t, o, h, l, c, v)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        ) {
            for b in bars {
                let _ = stmt.execute(params![symbol, resolution, b[0] as i64, b[1], b[2], b[3], b[4], b[5]]);
            }
        }
    }
    if let Some(ft) = floor_t {
        let _ = tx.execute(
            "INSERT INTO meta (symbol, resolution, floor_t) VALUES (?1, ?2, ?3)
             ON CONFLICT(symbol, resolution) DO UPDATE SET floor_t = excluded.floor_t",
            params![symbol, resolution, ft],
        );
    }
    let _ = tx.commit();
}

fn db_upsert_batch_sync(db: &Mutex<Connection>, batch: &[(String, String, [f64; 6])]) {
    if batch.is_empty() {
        return;
    }
    let mut conn = db.lock().unwrap();
    let Ok(tx) = conn.transaction() else { return };
    if let Ok(mut stmt) = tx.prepare_cached(
        "INSERT OR REPLACE INTO bars (symbol, resolution, t, o, h, l, c, v)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    ) {
        for (sym, res, b) in batch {
            let _ = stmt.execute(params![sym, res, b[0] as i64, b[1], b[2], b[3], b[4], b[5]]);
        }
    }
    let _ = tx.commit();
}

async fn flush_pending_live_bars(state: &Arc<DirectState>) {
    let batch = {
        let mut m = state.meta.lock().unwrap();
        if m.pending_live_bars.is_empty() {
            return;
        }
        std::mem::take(&mut m.pending_live_bars)
    };
    let db = state.db.clone();
    let _ = tokio::task::spawn_blocking(move || db_upsert_batch_sync(&db, &batch)).await;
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
    let clock_mode = std::env::var("MT5_SERVER_CLOCK")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "auto".to_string());

    let db = match init_db() {
        Ok(c) => Arc::new(Mutex::new(c)),
        Err(e) => {
            eprintln!("[mt5-direct] SQLite init failed ({e}); falling back to in-memory SQLite");
            Arc::new(Mutex::new(Connection::open_in_memory().expect("in-memory sqlite")))
        }
    };

    let state = Arc::new(DirectState {
        hub,
        db,
        clock_mode,
        clock: Mutex::new(BrokerClock::default()),
        meta: Mutex::new(MemMeta::default()),
        quotes: Mutex::new(HashMap::new()),
        subscribed: Mutex::new(HashSet::new()),
        pending: Mutex::new(HashMap::new()),
        ws_out_tx: Mutex::new(None),
        history_gate: AsyncMutex::new(()),
        seq: AtomicU64::new(1),
    });

    crate::rt::spawn(async move {
        let mut logged_wait = false;
        loop {
            match connect_async(&url).await {
                Ok((ws, _)) => {
                    logged_wait = false;
                    eprintln!("[mt5-direct] connected to {url}");
                    run_session(state.clone(), ws).await;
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

async fn load_catalog_and_clock(state: Arc<DirectState>, session: Arc<InternalSession>) {
    let Ok(WsReply::Json(resp)) = state.ws_rpc(json!({ "action": "catalog" })).await else {
        return;
    };
    let server = resp.get("server").and_then(Value::as_str).unwrap_or("");
    let offset_s = resp.get("offset_s").and_then(Value::as_i64).unwrap_or(7200);
    let server_now = resp.get("server_now").and_then(Value::as_i64).unwrap_or_else(|| crate::clock::now() as i64 + offset_s);

    let detected = BrokerClock::detect(&state.clock_mode, server, offset_s, server_now);
    *state.clock.lock().unwrap() = detected;
    eprintln!(
        "[mt5-direct] broker server={server:?} clock={:?} offset={}s",
        detected.kind, detected.current_offset_s
    );

    if let Some(syms_val) = resp.get("symbols") {
        if let Ok(entries) = serde_json::from_value::<Vec<CatalogEntry>>(syms_val.clone()) {
            let mw_tickers: Vec<String> = entries.iter().filter(|e| e.mw == 1).map(|e| e.t.clone()).collect();
            let total = entries.len();
            {
                let mut m = state.meta.lock().unwrap();
                m.catalog = entries;
                m.symbol_info.clear();
            }
            eprintln!("[mt5-direct] cached {total} symbols ({} in Market Watch)", mw_tickers.len());

            if !mw_tickers.is_empty() {
                session.feed(
                    &json!({
                        "jsonrpc": "2.0",
                        "method": "data.watchlists",
                        "params": {
                            "watchlists": [{
                                "id": "mt5-market-watch",
                                "name": "MT5 Market Watch",
                                "symbols": mw_tickers
                            }]
                        }
                    })
                    .to_string(),
                );
            }
        }
    }
}

async fn run_session(
    state: Arc<DirectState>,
    ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
) {
    let (mut ws_write, mut ws_read) = ws.split();
    let (ws_out_tx, mut ws_out_rx) = mpsc::unbounded_channel::<String>();
    {
        *state.ws_out_tx.lock().unwrap() = Some(ws_out_tx.clone());
    }

    let existing_syms: Vec<String> = state.subscribed.lock().unwrap().iter().cloned().collect();
    for sym in existing_syms {
        let _ = ws_out_tx.send(json!({ "action": "subscribe", "symbol": sym, "timeframe": "M1" }).to_string());
        let _ = ws_out_tx.send(json!({ "action": "subscribe", "symbol": sym, "timeframe": "D1" }).to_string());
    }

    let (session, mut ot_rx, mut ot_closed) =
        state.hub.attach_internal(PLUGIN_ID, PLUGIN_VERSION, API_VERSION);
    let session = Arc::new(session);

    // Fetch catalog & clock once in background upon connect
    crate::rt::spawn(load_catalog_and_clock(state.clone(), session.clone()));

    let mut flush_tick = tokio::time::interval(DISK_FLUSH_INTERVAL);
    flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut ping_tick = tokio::time::interval(WS_PING_INTERVAL);
    ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = &mut ot_closed => break,

            _ = flush_tick.tick() => {
                flush_pending_live_bars(&state).await;
            }

            _ = ping_tick.tick() => {
                if ws_write.send(Message::Ping(Vec::new().into())).await.is_err() {
                    break;
                }
            }

            Some(line) = ws_out_rx.recv() => {
                if ws_write.send(Message::Text(line)).await.is_err() {
                    break;
                }
            }

            Some(ot_line) = ot_rx.recv() => {
                let Ok(msg) = serde_json::from_str::<Value>(&ot_line) else { continue };
                let Some(method) = msg.get("method").and_then(Value::as_str) else { continue };
                let params = msg.get("params").cloned().unwrap_or(Value::Null);
                let ot_id = msg.get("id").and_then(Value::as_u64);

                if ot_id.is_none() {
                    handle_notification(&state, method, params);
                } else if let Some(id) = ot_id {
                    let st = state.clone();
                    let sess = session.clone();
                    let m = method.to_string();
                    crate::rt::spawn(async move {
                        handle_request(st, sess, id, &m, params).await;
                    });
                }
            }

            msg = ws_read.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        handle_ws_text(&state, &session, text.as_str());
                    }
                    Some(Ok(Message::Binary(bin))) => {
                        handle_ws_binary(&state, &bin);
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    Some(Ok(_)) => {}
                }
            }
        }
    }

    flush_pending_live_bars(&state).await;
    {
        *state.ws_out_tx.lock().unwrap() = None;
    }
    state.pending.lock().unwrap().clear();
    drop(session);
}

fn handle_notification(state: &DirectState, method: &str, params: Value) {
    if method == "data.subscribe" {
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
}

async fn check_sqlite_cache(
    state: &Arc<DirectState>,
    ticker: &str,
    resolution: &str,
    from: i64,
    to: i64,
    count_back: usize,
    step: i64,
) -> (Vec<[f64; 6]>, bool, bool, Option<i64>, Option<i64>) {
    let db = state.db.clone();
    let sym = ticker.to_string();
    let res = resolution.to_string();
    let (slice, floor_t) = tokio::task::spawn_blocking(move || db_query_sync(&db, &sym, &res, from, to, count_back))
        .await
        .unwrap_or_default();

    let target_to = to.min(crate::clock::now() as i64);
    let hit_floor = floor_t.is_some_and(|floor| from <= floor || slice.first().is_some_and(|b| (b[0] as i64) <= floor));

    let need_tail = !hit_floor
        && slice.len() < count_back
        && slice.first().map_or(true, |b| (b[0] as i64) > from + step * 2);

    let head_recent = state
        .meta
        .lock()
        .unwrap()
        .head_synced
        .get(&(ticker.to_string(), resolution.to_string()))
        .is_some_and(|t| t.elapsed() < Duration::from_secs(30));

    let need_head = !head_recent
        && slice.last().map_or(true, |b| (b[0] as i64) < target_to - step * 2);

    let first_t = slice.first().map(|b| b[0] as i64);
    let latest_t = slice.last().map(|b| b[0] as i64);
    (slice, need_tail, need_head, first_t, latest_t)
}

async fn handle_request(
    state: Arc<DirectState>,
    session: Arc<InternalSession>,
    id: u64,
    method: &str,
    params: Value,
) {
    match method {
        "data.search" => {
            let query = params.get("query").and_then(Value::as_str).unwrap_or("");
            let q_up = query.trim().to_ascii_uppercase();

            // Search in RAM catalog first (0ms, zero MT5 load)
            let local_matches: Option<Vec<Value>> = {
                let m = state.meta.lock().unwrap();
                if m.catalog.is_empty() {
                    None
                } else {
                    let rows = m
                        .catalog
                        .iter()
                        .filter(|e| {
                            q_up.is_empty()
                                || e.t.to_ascii_uppercase().contains(&q_up)
                                || e.d.to_ascii_uppercase().contains(&q_up)
                        })
                        .take(50)
                        .map(|e| {
                            json!({
                                "ticker": e.t,
                                "description": e.d,
                                "type": e.k
                            })
                        })
                        .collect();
                    Some(rows)
                }
            };

            if let Some(syms) = local_matches {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": { "symbols": syms } }).to_string());
                return;
            }

            match state.ws_rpc(json!({ "action": "search", "query": query })).await {
                Ok(WsReply::Json(resp)) => {
                    let syms = resp.get("symbols").cloned().unwrap_or_else(|| json!([]));
                    session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": { "symbols": syms } }).to_string());
                }
                _ => {
                    session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": { "symbols": [] } }).to_string());
                }
            }
        }
        "data.symbolInfo" => {
            let Some(ticker) = params.get("ticker").and_then(Value::as_str) else {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32602, "message": "Missing ticker" } }).to_string());
                return;
            };
            if let Some(cached) = state.meta.lock().unwrap().symbol_info.get(ticker).cloned() {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": cached }).to_string());
                return;
            }
            let (zone, shift) = state.clock.lock().unwrap().zone_and_shift();
            match state
                .ws_rpc(json!({ "action": "symbol_info", "symbol": ticker, "shift": shift, "zone": zone }))
                .await
            {
                Ok(WsReply::Json(resp)) => {
                    if let Some(info) = resp.get("info").cloned() {
                        state.meta.lock().unwrap().symbol_info.insert(ticker.to_string(), info.clone());
                        session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": info }).to_string());
                    } else {
                        session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32004, "message": format!("Unknown symbol {ticker}") } }).to_string());
                    }
                }
                Err(e) => {
                    let code = if e.starts_with("Unknown symbol") { -32004 } else { -32000 };
                    session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": e } }).to_string());
                }
                _ => {}
            }
        }
        "data.bars" => {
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
            let count_back = params
                .get("countBack")
                .and_then(Value::as_u64)
                .unwrap_or(1000)
                .clamp(1, 5000) as usize;

            flush_pending_live_bars(&state).await;

            let (slice, need_tail, need_head, _, _) =
                check_sqlite_cache(&state, &ticker, &resolution, from, to, count_back, step).await;
            if !need_tail && !need_head {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": { "bars": slice } }).to_string());
                return;
            }

            let _gate = state.history_gate.lock().await;
            let (slice, need_tail, need_head, first_t, latest_t) =
                check_sqlite_cache(&state, &ticker, &resolution, from, to, count_back, step).await;
            if !need_tail && !need_head {
                session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": { "bars": slice } }).to_string());
                return;
            }

            let daily = mt5_tf == "D1";
            let clk = *state.clock.lock().unwrap();
            let mut last_err: Option<String> = None;

            if need_head {
                let target_to = to.min(crate::clock::now() as i64);
                let head_count = match latest_t {
                    Some(lt) => (((target_to - lt).max(0) / step) + 10).clamp(10, 5000) as usize,
                    None => count_back,
                };
                match state
                    .ws_rpc(json!({
                        "action": "history",
                        "symbol": ticker,
                        "timeframe": mt5_tf,
                        "to": clk.to_server(to),
                        "count": head_count
                    }))
                    .await
                {
                    Ok(WsReply::Bars(mut bars)) => {
                        for b in &mut bars {
                            b[0] = clk.bar_time_to_utc(b[0] as i64, daily) as f64;
                        }
                        let got = bars.len();
                        let floor = if got < head_count {
                            bars.first().map(|b| b[0] as i64)
                        } else {
                            None
                        };
                        let db = state.db.clone();
                        let sym = ticker.clone();
                        let res = resolution.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            db_upsert_series_sync(&db, &sym, &res, &bars, floor)
                        })
                        .await;
                        state
                            .meta
                            .lock()
                            .unwrap()
                            .head_synced
                            .insert((ticker.clone(), resolution.clone()), Instant::now());
                    }
                    Err(e) => last_err = Some(e),
                    _ => {}
                }
            }

            let (slice_after, still_need_tail, _, first_after, _) =
                check_sqlite_cache(&state, &ticker, &resolution, from, to, count_back, step).await;
            if need_tail && still_need_tail && last_err.is_none() {
                if let Some(ft) = first_after.or(first_t) {
                    let tail_to_utc = if daily { ft - 12 * 3600 } else { ft - 1 };
                    let missing = count_back.saturating_sub(slice_after.len()).clamp(10, 5000);
                    match state
                        .ws_rpc(json!({
                            "action": "history",
                            "symbol": ticker,
                            "timeframe": mt5_tf,
                            "to": clk.to_server(tail_to_utc),
                            "count": missing
                        }))
                        .await
                    {
                        Ok(WsReply::Bars(mut bars)) => {
                            for b in &mut bars {
                                b[0] = clk.bar_time_to_utc(b[0] as i64, daily) as f64;
                            }
                            let got = bars.len();
                            let floor = if got < missing {
                                bars.first().map(|b| b[0] as i64).or(Some(ft))
                            } else {
                                None
                            };
                            let db = state.db.clone();
                            let sym = ticker.clone();
                            let res = resolution.clone();
                            let _ = tokio::task::spawn_blocking(move || {
                                db_upsert_series_sync(&db, &sym, &res, &bars, floor)
                            })
                            .await;
                        }
                        Err(e) => last_err = Some(e),
                        _ => {}
                    }
                }
            }

            let (out, _, _, _, _) = check_sqlite_cache(&state, &ticker, &resolution, from, to, count_back, step).await;
            if out.is_empty() {
                if let Some(e) = last_err {
                    session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32000, "message": e } }).to_string());
                    return;
                }
            }
            session.feed(&json!({ "jsonrpc": "2.0", "id": id, "result": { "bars": out } }).to_string());
        }
        _ => {
            session.feed(&json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32601, "message": format!("Method not found: {method}") } }).to_string());
        }
    }
}

fn handle_ws_text(state: &Arc<DirectState>, session: &Arc<InternalSession>, text: &str) {
    let Ok(val) = serde_json::from_str::<Value>(text) else { return };
    let kind = val.get("kind").and_then(Value::as_str).unwrap_or("");

    if kind == "live" {
        handle_live(state, session, &val);
        return;
    }

    let Some(ws_id) = val.get("id").and_then(Value::as_str) else { return };
    let Some(tx) = state.pending.lock().unwrap().remove(ws_id) else { return };

    if let Some(err) = val.get("error").and_then(Value::as_str) {
        let _ = tx.send(Err(err.to_string()));
    } else {
        let _ = tx.send(Ok(WsReply::Json(val)));
    }
}

fn handle_ws_binary(state: &DirectState, bin: &[u8]) {
    if bin.len() < 10 || &bin[..4] != b"GRHB" {
        return;
    }
    let id_len = u16::from_le_bytes([bin[4], bin[5]]) as usize;
    if bin.len() < 6 + id_len + 4 {
        return;
    }
    let Ok(ws_id) = std::str::from_utf8(&bin[6..6 + id_len]) else { return };
    let count_off = 6 + id_len;
    let count = u32::from_le_bytes(bin[count_off..count_off + 4].try_into().unwrap()) as usize;
    let data_off = count_off + 4;
    if bin.len() < data_off + count * ROW_BYTES {
        return;
    }

    let mut bars = Vec::with_capacity(count);
    for chunk in bin[data_off..data_off + count * ROW_BYTES].chunks_exact(ROW_BYTES) {
        let f = |i: usize| f64::from_le_bytes(chunk[i * 8..(i + 1) * 8].try_into().unwrap());
        bars.push([f(0), f(1), f(2), f(3), f(4), f(5)]);
    }
    bars.sort_by(|a, b| a[0].total_cmp(&b[0]));

    if let Some(tx) = state.pending.lock().unwrap().remove(ws_id) {
        let _ = tx.send(Ok(WsReply::Bars(bars)));
    }
}

fn handle_live(state: &Arc<DirectState>, session: &Arc<InternalSession>, val: &Value) {
    let Some(symbol) = val.get("symbol").and_then(Value::as_str) else { return };
    let Some(tf) = val.get("timeframe").and_then(Value::as_str) else { return };
    let Some(rates_val) = val.get("rates") else { return };
    let Ok(rates) = serde_json::from_value::<Vec<MqlRate>>(rates_val.clone()) else { return };
    if rates.is_empty() {
        return;
    }

    let daily = tf == "D1";
    let clk = *state.clock.lock().unwrap();

    if rates.len() >= 2 {
        let res = if daily { "1D" } else { "1" };
        let mut m = state.meta.lock().unwrap();
        for r in &rates[..rates.len() - 1] {
            let utc = clk.bar_time_to_utc(r.time, daily);
            m.pending_live_bars
                .push((symbol.to_string(), res.to_string(), r.to_bar_with_time(utc)));
        }
    }

    let last = rates.last().unwrap();
    let last_utc = clk.bar_time_to_utc(last.time, daily);
    let last_bar = last.to_bar_with_time(last_utc);

    let quote = {
        let mut quotes = state.quotes.lock().unwrap();
        let qs = quotes.entry(symbol.to_string()).or_default();
        if tf == "M1" {
            qs.minute = Some(last_bar);
            qs.price = Some(last.close);
        } else if daily {
            if rates.len() >= 2 {
                qs.prev_close = Some(rates[rates.len() - 2].close);
            }
            qs.day = Some(last_bar);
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

    session.feed(
        &json!({
            "jsonrpc": "2.0",
            "method": "data.quote",
            "params": quote
        })
        .to_string(),
    );
}