use std::{
    collections::VecDeque,
    io::{self, stdout},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::Result;
use async_trait::async_trait;
use ccxt_connectivity::{
    BoxedIo, ConnectError, ConnectionEngine, ConnectionMetadata, EndpointConfig, FailureClass,
    ProtocolReadinessHandle, ProtocolSessionFactory, global_engine,
};
use crossterm::{
    event::{Event, EventStream, KeyCode, KeyEventKind},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use futures_util::{SinkExt, StreamExt};
use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    layout::{Alignment, Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, Cell, Gauge, Paragraph, Row, Sparkline, Table, Wrap},
};
use serde_json::Value as LegacyValue;
use sonic_rs::Value as SonicValue;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::MissedTickBehavior,
};
use tokio_tungstenite::{WebSocketStream, client_async, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

const SAMPLE_CAPACITY: usize = 4096;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

struct ParserSessionFactory {
    url: String,
}

#[async_trait]
impl ProtocolSessionFactory for ParserSessionFactory {
    type Session = WebSocketStream<BoxedIo>;

    async fn open(
        &self,
        _endpoint: &EndpointConfig,
        io: BoxedIo,
        _metadata: &ConnectionMetadata,
    ) -> std::result::Result<Self::Session, ConnectError> {
        client_async(self.url.as_str(), io)
            .await
            .map(|(socket, _)| socket)
            .map_err(|error| {
                ConnectError::new(
                    FailureClass::ProtocolHandshake,
                    format!("WebSocket upgrade failed: {error}"),
                )
            })
    }
}

enum ParserSocket {
    Managed {
        socket: Box<WebSocketStream<BoxedIo>>,
        readiness: ProtocolReadinessHandle,
        engine: Arc<ConnectionEngine>,
        metadata: ConnectionMetadata,
    },
    Legacy(Box<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Feed {
    AggTrade,
    Kline,
}

impl Feed {
    const ALL: [Self; 2] = [Self::AggTrade, Self::Kline];

    fn label(self) -> &'static str {
        match self {
            Self::AggTrade => "aggTrade",
            Self::Kline => "kline_1m",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::AggTrade => 0,
            Self::Kline => 1,
        }
    }
}

#[derive(Default)]
struct Samples {
    values: VecDeque<u64>,
    total: u128,
    count: u64,
    last: u64,
}

impl Samples {
    fn push(&mut self, value: u64) {
        self.last = value;
        self.total += u128::from(value);
        self.count += 1;
        if self.values.len() == SAMPLE_CAPACITY {
            self.values.pop_front();
        }
        self.values.push_back(value);
    }

    fn snapshot(&self) -> SampleView {
        let trend = self.values.iter().copied().collect();
        let mut values: Vec<_> = self.values.iter().copied().collect();
        values.sort_unstable();
        SampleView {
            count: self.count,
            last: self.last,
            average: if self.count == 0 {
                0
            } else {
                (self.total / u128::from(self.count)) as u64
            },
            p50: percentile(&values, 50),
            p95: percentile(&values, 95),
            p99: percentile(&values, 99),
            trend,
        }
    }
}

#[derive(Default)]
struct SampleView {
    count: u64,
    last: u64,
    average: u64,
    p50: u64,
    p95: u64,
    p99: u64,
    trend: Vec<u64>,
}

fn percentile(sorted: &[u64], percentile: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let index = ((sorted.len() - 1) * percentile).div_ceil(100);
    sorted[index]
}

struct AppState {
    started: Instant,
    status: String,
    sonic: [Samples; 2],
    serde: [Samples; 2],
    event_latency_ms: [Samples; 2],
    parser_errors: [u64; 2],
    conversion_errors: u64,
    mismatches: u64,
    messages: u64,
    latest_trade: String,
    latest_kline: String,
}

impl Default for AppState {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            status: "starting".into(),
            sonic: Default::default(),
            serde: Default::default(),
            event_latency_ms: Default::default(),
            parser_errors: [0; 2],
            conversion_errors: 0,
            mismatches: 0,
            messages: 0,
            latest_trade: "waiting for aggTrade".into(),
            latest_kline: "waiting for kline_1m".into(),
        }
    }
}

struct TerminalGuard;

impl TerminalGuard {
    fn enter() -> Result<Self> {
        enable_raw_mode()?;
        execute!(stdout(), EnterAlternateScreen)?;
        Ok(Self)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(stdout(), LeaveAlternateScreen);
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    eprintln!("MODE=raw-parser-baseline CONNECTIVITY=managed-when-configured");
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let symbol = normalize_symbol(std::env::args().nth(1).as_deref().unwrap_or("btcusdt"))?;
    let endpoint = std::env::var("BINANCE_WS_ENDPOINT")
        .unwrap_or_else(|_| "wss://stream.binance.com:9443".into());
    let url = format!(
        "{}/stream?streams={symbol}@aggTrade/{symbol}@kline_1m",
        endpoint.trim_end_matches('/')
    );
    let state = Arc::new(Mutex::new(AppState::default()));
    let cancel = CancellationToken::new();
    let reader = tokio::spawn(websocket_loop(url.clone(), state.clone(), cancel.clone()));

    let guard = TerminalGuard::enter()?;
    let mut terminal = Terminal::new(CrosstermBackend::new(stdout()))?;
    terminal.clear()?;
    let ui_result = run_ui(&mut terminal, &symbol, &url, &state, &cancel).await;
    cancel.cancel();
    let _ = reader.await;
    drop(guard);
    ui_result
}

fn normalize_symbol(raw: &str) -> Result<String> {
    let symbol = raw.replace(['/', '-', '_'], "").to_ascii_lowercase();
    anyhow::ensure!(
        !symbol.is_empty() && symbol.chars().all(|c| c.is_ascii_alphanumeric()),
        "symbol must contain only ASCII letters and digits"
    );
    Ok(symbol)
}

async fn run_ui(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    symbol: &str,
    url: &str,
    state: &Arc<Mutex<AppState>>,
    cancel: &CancellationToken,
) -> Result<()> {
    let mut events = EventStream::new();
    let mut ticker = tokio::time::interval(Duration::from_millis(250));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let snapshot = snapshot(state);
                terminal.draw(|frame| draw(frame, symbol, url, &snapshot))?;
            }
            event = events.next() => {
                match event.transpose()? {
                    Some(Event::Key(key)) if key.kind == KeyEventKind::Press
                        && matches!(key.code, KeyCode::Char('q') | KeyCode::Esc) => break,
                    Some(_) => {}
                    None => break,
                }
            }
            result = tokio::signal::ctrl_c() => {
                result?;
                break;
            }
            _ = cancel.cancelled() => break,
        }
    }
    Ok(())
}

async fn websocket_loop(url: String, state: Arc<Mutex<AppState>>, cancel: CancellationToken) {
    loop {
        set_status(&state, "connecting");
        let connection = tokio::select! {
            _ = cancel.cancelled() => return,
            result = connect_parser_socket(&url) => result,
        };
        match connection {
            Ok(ParserSocket::Managed {
                socket,
                readiness,
                engine,
                metadata,
            }) => {
                set_status(
                    &state,
                    &format!(
                        "connected managed stage={} ip={}",
                        metadata.stage_id, metadata.remote_ip
                    ),
                );
                if consume_socket(
                    *socket,
                    &state,
                    &cancel,
                    Some(readiness),
                    Some((engine, metadata)),
                )
                .await
                {
                    return;
                }
            }
            Ok(ParserSocket::Legacy(socket)) => {
                set_status(&state, "connected legacy");
                if consume_socket(*socket, &state, &cancel, None, None).await {
                    return;
                }
            }
            Err(error) => set_status(&state, &format!("connect error: {error:#}")),
        }

        if cancel.is_cancelled() {
            return;
        }
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(3)) => {}
        }
        set_status(&state, "reconnecting in 1s");
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
    }
}

async fn connect_parser_socket(url: &str) -> Result<ParserSocket> {
    let parsed = url::Url::parse(url)?;
    let host = parsed
        .host_str()
        .ok_or_else(|| anyhow::anyhow!("WebSocket URL has no host"))?;
    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| anyhow::anyhow!("WebSocket URL has no port"))?;
    if let Some(engine) = global_engine().await?
        && let Some(connector_id) = engine.connector_for_endpoint(host, port)
    {
        let connector_id = connector_id.to_owned();
        let ready = engine
            .connect(
                &connector_id,
                &ParserSessionFactory {
                    url: url.to_owned(),
                },
            )
            .await?;
        return Ok(ParserSocket::Managed {
            socket: Box::new(ready.session),
            readiness: ready.readiness,
            engine,
            metadata: ready.metadata,
        });
    }

    let (socket, _) = tokio::time::timeout(CONNECT_TIMEOUT, connect_async(url))
        .await
        .map_err(|_| anyhow::anyhow!("connect timeout after {}s", CONNECT_TIMEOUT.as_secs()))??;
    Ok(ParserSocket::Legacy(Box::new(socket)))
}

async fn consume_socket<S>(
    mut socket: WebSocketStream<S>,
    state: &Arc<Mutex<AppState>>,
    cancel: &CancellationToken,
    mut readiness: Option<ProtocolReadinessHandle>,
    connectivity: Option<(Arc<ConnectionEngine>, ConnectionMetadata)>,
) -> bool
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                let _ = socket.close(None).await;
                return true;
            }
            message = socket.next() => match message {
                Some(Ok(Message::Text(text))) => {
                    promote_if_valid(text.as_bytes(), &mut readiness);
                    benchmark_message(text.as_bytes(), state);
                }
                Some(Ok(Message::Binary(bytes))) => {
                    promote_if_valid(&bytes, &mut readiness);
                    benchmark_message(&bytes, state);
                }
                Some(Ok(Message::Ping(payload))) => {
                    if socket.send(Message::Pong(payload)).await.is_err() { break; }
                }
                Some(Ok(Message::Pong(_))) => promote_readiness(&mut readiness),
                Some(Ok(Message::Close(_))) | None => break,
                Some(Ok(_)) => {}
                Some(Err(error)) => {
                    set_status(state, &format!("socket error: {error}"));
                    break;
                }
            }
        }
    }
    if let Some((engine, metadata)) = connectivity {
        tokio::spawn(async move {
            let _ = engine
                .record_runtime_failure(&metadata, FailureClass::ApplicationUnavailable)
                .await;
        });
    }
    false
}

fn promote_if_valid(bytes: &[u8], readiness: &mut Option<ProtocolReadinessHandle>) {
    if sonic_rs::from_slice::<SonicValue>(bytes).is_ok() {
        promote_readiness(readiness);
    }
}

fn promote_readiness(readiness: &mut Option<ProtocolReadinessHandle>) {
    if let Some(readiness) = readiness.take() {
        tokio::spawn(async move {
            let _ = readiness.mark_ready().await;
        });
    }
}

fn benchmark_message(bytes: &[u8], state: &Arc<Mutex<AppState>>) {
    let sequence = state.lock().unwrap_or_else(|e| e.into_inner()).messages;

    let (sonic, sonic_ns, serde, serde_ns) = if sequence.is_multiple_of(2) {
        let (sonic, sonic_ns) = timed_sonic(bytes);
        let (serde, serde_ns) = timed_serde(bytes);
        (sonic, sonic_ns, serde, serde_ns)
    } else {
        let (serde, serde_ns) = timed_serde(bytes);
        let (sonic, sonic_ns) = timed_sonic(bytes);
        (sonic, sonic_ns, serde, serde_ns)
    };

    // Convert only after the timed native Sonic parse. The compatibility tree
    // is used for value comparison and the dashboard's human-readable fields.
    let sonic_legacy = sonic
        .as_ref()
        .ok()
        .and_then(|value| serde_json::to_value(value).ok());
    let sonic_conversion_failed = sonic.is_ok() && sonic_legacy.is_none();
    let canonical = sonic_legacy.as_ref().or_else(|| serde.as_ref().ok());
    let feed = canonical.and_then(classify);
    let mut app = state.lock().unwrap_or_else(|e| e.into_inner());
    app.messages += 1;
    let Some(feed) = feed else {
        app.parser_errors[0] += u64::from(sonic.is_err());
        app.parser_errors[1] += u64::from(serde.is_err());
        return;
    };
    let index = feed.index();
    if sonic.is_ok() {
        app.sonic[index].push(sonic_ns);
    } else {
        app.parser_errors[0] += 1;
    }
    if serde.is_ok() {
        app.serde[index].push(serde_ns);
    } else {
        app.parser_errors[1] += 1;
    }
    if sonic_conversion_failed {
        app.conversion_errors += 1;
    }
    if let (Some(left), Ok(right)) = (&sonic_legacy, &serde)
        && left != right
    {
        app.mismatches += 1;
    }
    if let Some(value) = canonical {
        update_market_view(&mut app, feed, value);
    }
}

fn timed_sonic(bytes: &[u8]) -> (sonic_rs::Result<SonicValue>, u64) {
    let started = Instant::now();
    let result = sonic_rs::from_slice(bytes);
    (result, nanos(started.elapsed()))
}

fn timed_serde(bytes: &[u8]) -> (serde_json::Result<LegacyValue>, u64) {
    let started = Instant::now();
    let result = serde_json::from_slice(bytes);
    (result, nanos(started.elapsed()))
}

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().min(u128::from(u64::MAX)) as u64
}

fn classify(value: &LegacyValue) -> Option<Feed> {
    let event = value.get("data")?.get("e")?.as_str()?;
    match event {
        "aggTrade" => Some(Feed::AggTrade),
        "kline" => Some(Feed::Kline),
        _ => None,
    }
}

fn update_market_view(app: &mut AppState, feed: Feed, value: &LegacyValue) {
    let data = &value["data"];
    if let Some(event_ms) = data.get("E").and_then(LegacyValue::as_u64) {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        app.event_latency_ms[feed.index()].push(now_ms.saturating_sub(event_ms));
    }
    match feed {
        Feed::AggTrade => {
            app.latest_trade = format!(
                "price={}  qty={}  maker={}  id={}",
                text_field(data, "p"),
                text_field(data, "q"),
                text_field(data, "m"),
                text_field(data, "a")
            );
        }
        Feed::Kline => {
            let kline = &data["k"];
            app.latest_kline = format!(
                "O={}  H={}  L={}  C={}  volume={}  closed={}",
                text_field(kline, "o"),
                text_field(kline, "h"),
                text_field(kline, "l"),
                text_field(kline, "c"),
                text_field(kline, "v"),
                text_field(kline, "x")
            );
        }
    }
}

fn text_field(value: &LegacyValue, key: &str) -> String {
    value
        .get(key)
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string())
        })
        .unwrap_or_else(|| "-".into())
}

fn set_status(state: &Arc<Mutex<AppState>>, status: &str) {
    state.lock().unwrap_or_else(|e| e.into_inner()).status = status.into();
}

struct AppSnapshot {
    uptime: Duration,
    status: String,
    sonic: [SampleView; 2],
    serde: [SampleView; 2],
    latency: [SampleView; 2],
    parser_errors: [u64; 2],
    conversion_errors: u64,
    mismatches: u64,
    messages: u64,
    latest_trade: String,
    latest_kline: String,
}

fn snapshot(state: &Arc<Mutex<AppState>>) -> AppSnapshot {
    let app = state.lock().unwrap_or_else(|e| e.into_inner());
    AppSnapshot {
        uptime: app.started.elapsed(),
        status: app.status.clone(),
        sonic: [app.sonic[0].snapshot(), app.sonic[1].snapshot()],
        serde: [app.serde[0].snapshot(), app.serde[1].snapshot()],
        latency: [
            app.event_latency_ms[0].snapshot(),
            app.event_latency_ms[1].snapshot(),
        ],
        parser_errors: app.parser_errors,
        conversion_errors: app.conversion_errors,
        mismatches: app.mismatches,
        messages: app.messages,
        latest_trade: app.latest_trade.clone(),
        latest_kline: app.latest_kline.clone(),
    }
}

fn draw(frame: &mut ratatui::Frame<'_>, symbol: &str, url: &str, app: &AppSnapshot) {
    let canvas = frame.area();
    frame.render_widget(
        Block::default().style(Style::default().bg(Color::Rgb(6, 10, 18))),
        canvas,
    );
    let areas = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(5),
            Constraint::Length(9),
            Constraint::Length(9),
            Constraint::Length(6),
            Constraint::Min(5),
        ])
        .split(canvas);

    let header = Paragraph::new(Line::from(vec![
        Span::styled(
            " ◈ SONIC LIVE ",
            Style::default()
                .fg(Color::Black)
                .bg(Color::LightCyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!("  {symbol}  "),
            Style::default()
                .fg(Color::LightCyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!(
                "{}  •  {:02}:{:02} uptime  •  {:.1} msg/s  ",
                app.status,
                app.uptime.as_secs() / 60,
                app.uptime.as_secs() % 60,
                app.messages as f64 / app.uptime.as_secs_f64().max(0.001),
            ),
            Style::default().fg(status_color(&app.status)),
        ),
        Span::styled(" q/Esc quit ", Style::default().fg(Color::DarkGray)),
    ]))
    .block(dashboard_block("BINANCE WEBSOCKET PARSER BENCHMARK"));
    frame.render_widget(header, areas[0]);

    let kpis = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Ratio(1, 4); 4])
        .split(areas[1]);
    let agg_gain = speedup(
        &app.sonic[Feed::AggTrade.index()],
        &app.serde[Feed::AggTrade.index()],
    );
    let kline_gain = speedup(
        &app.sonic[Feed::Kline.index()],
        &app.serde[Feed::Kline.index()],
    );
    let issues = app.parser_errors.iter().sum::<u64>() + app.conversion_errors + app.mismatches;
    let integrity = if app.messages == 0 {
        1.0
    } else {
        1.0 - (issues as f64 / app.messages as f64).clamp(0.0, 1.0)
    };
    render_kpi(
        frame,
        kpis[0],
        "MESSAGES",
        app.messages.to_string(),
        format!(
            "{:.1} per second",
            app.messages as f64 / app.uptime.as_secs_f64().max(0.001)
        ),
        Color::LightCyan,
    );
    render_kpi(
        frame,
        kpis[1],
        "AGGTRADE GAIN",
        format_gain(agg_gain),
        "Serde p50 / Sonic p50".into(),
        gain_color(agg_gain),
    );
    render_kpi(
        frame,
        kpis[2],
        "KLINE GAIN",
        format_gain(kline_gain),
        "Serde p50 / Sonic p50".into(),
        gain_color(kline_gain),
    );
    let integrity_gauge = Gauge::default()
        .block(dashboard_block("INTEGRITY"))
        .gauge_style(
            Style::default()
                .fg(if issues == 0 {
                    Color::LightGreen
                } else {
                    Color::Yellow
                })
                .bg(Color::Rgb(18, 27, 39))
                .add_modifier(Modifier::BOLD),
        )
        .ratio(integrity)
        .label(format!("{:.2}% clean", integrity * 100.0));
    frame.render_widget(integrity_gauge, kpis[3]);

    let mut rows = Vec::new();
    for feed in Feed::ALL {
        let i = feed.index();
        let gain = speedup(&app.sonic[i], &app.serde[i]);
        rows.push(metric_row(
            feed.label(),
            "sonic-rs",
            &app.sonic[i],
            Color::LightGreen,
            format_gain(gain),
        ));
        rows.push(metric_row(
            feed.label(),
            "serde_json",
            &app.serde[i],
            Color::LightBlue,
            "baseline".into(),
        ));
    }
    let parser_table = Table::new(
        rows,
        [
            Constraint::Length(11),
            Constraint::Length(12),
            Constraint::Length(10),
            Constraint::Length(11),
            Constraint::Length(11),
            Constraint::Length(11),
            Constraint::Length(11),
            Constraint::Length(11),
            Constraint::Length(10),
        ],
    )
    .header(
        Row::new([
            "feed", "parser", "count", "last", "mean", "p50", "p95", "p99", "gain",
        ])
        .style(
            Style::default()
                .fg(Color::LightCyan)
                .add_modifier(Modifier::BOLD),
        )
        .bottom_margin(1),
    )
    .block(dashboard_block("PARSER LATENCY · rolling 4096 samples"));
    frame.render_widget(parser_table, areas[2]);

    let trends = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Ratio(1, 4); 4])
        .split(areas[3]);
    render_trend(
        frame,
        trends[0],
        "aggTrade · Sonic",
        &app.sonic[Feed::AggTrade.index()].trend,
        Color::LightGreen,
    );
    render_trend(
        frame,
        trends[1],
        "aggTrade · Serde",
        &app.serde[Feed::AggTrade.index()].trend,
        Color::LightBlue,
    );
    render_trend(
        frame,
        trends[2],
        "kline · Sonic",
        &app.sonic[Feed::Kline.index()].trend,
        Color::LightGreen,
    );
    render_trend(
        frame,
        trends[3],
        "kline · Serde",
        &app.serde[Feed::Kline.index()].trend,
        Color::LightBlue,
    );

    let latency_rows = Feed::ALL.map(|feed| {
        let view = &app.latency[feed.index()];
        Row::new([
            Cell::from(feed.label()).style(Style::default().fg(Color::LightMagenta)),
            Cell::from(view.count.to_string()),
            Cell::from(format!("{} ms", view.last)),
            Cell::from(format!("{} ms", view.p50)),
            Cell::from(format!("{} ms", view.p95)),
            Cell::from(format!("{} ms", view.p99)),
        ])
    });
    let latency_table = Table::new(
        latency_rows,
        [
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(12),
        ],
    )
    .header(
        Row::new(["feed", "count", "last", "p50", "p95", "p99"]).style(
            Style::default()
                .fg(Color::LightMagenta)
                .add_modifier(Modifier::BOLD),
        ),
    )
    .block(dashboard_block(
        "WIRE LATENCY · exchange event → local receive · clock-skew sensitive",
    ));
    frame.render_widget(latency_table, areas[4]);

    let details = Paragraph::new(vec![
        Line::from(vec![
            Span::styled("TRADE  ", Style::default().fg(Color::LightGreen)),
            Span::raw(&app.latest_trade),
        ]),
        Line::from(vec![
            Span::styled("KLINE  ", Style::default().fg(Color::LightBlue)),
            Span::raw(&app.latest_kline),
        ]),
        Line::from(vec![
            Span::styled("VALID  ", Style::default().fg(Color::Yellow)),
            Span::raw(format!(
                "parse errors sonic={} serde={}  conversions={}  mismatches={}  •  parser order alternates",
                app.parser_errors[0],
                app.parser_errors[1],
                app.conversion_errors,
                app.mismatches
            )),
        ]),
        Line::from(vec![
            Span::styled("SOURCE ", Style::default().fg(Color::DarkGray)),
            Span::raw(url),
        ]),
    ])
    .wrap(Wrap { trim: true })
    .block(dashboard_block("LIVE MARKET / VALIDATION"));
    frame.render_widget(details, areas[5]);
}

fn dashboard_block(title: &str) -> Block<'_> {
    Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(Color::Rgb(35, 78, 98)))
        .title(Span::styled(
            format!(" {title} "),
            Style::default()
                .fg(Color::Gray)
                .add_modifier(Modifier::BOLD),
        ))
}

fn render_kpi(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    title: &str,
    value: String,
    note: String,
    color: Color,
) {
    let card = Paragraph::new(vec![
        Line::from(Span::styled(
            value,
            Style::default().fg(color).add_modifier(Modifier::BOLD),
        )),
        Line::from(Span::styled(note, Style::default().fg(Color::DarkGray))),
    ])
    .alignment(Alignment::Center)
    .block(dashboard_block(title));
    frame.render_widget(card, area);
}

fn render_trend(
    frame: &mut ratatui::Frame<'_>,
    area: Rect,
    title: &str,
    data: &[u64],
    color: Color,
) {
    let sparkline = Sparkline::default()
        .block(dashboard_block(title))
        .data(data)
        .style(Style::default().fg(color));
    frame.render_widget(sparkline, area);
}

fn speedup(sonic: &SampleView, serde: &SampleView) -> Option<f64> {
    (sonic.p50 > 0 && serde.p50 > 0).then(|| serde.p50 as f64 / sonic.p50 as f64)
}

fn format_gain(gain: Option<f64>) -> String {
    gain.map_or_else(|| "warming".into(), |value| format!("{value:.2}x"))
}

fn gain_color(gain: Option<f64>) -> Color {
    match gain {
        Some(value) if value >= 1.0 => Color::LightGreen,
        Some(_) => Color::LightRed,
        None => Color::Yellow,
    }
}

fn status_color(status: &str) -> Color {
    if status == "connected" {
        Color::LightGreen
    } else if status.contains("error") {
        Color::LightRed
    } else {
        Color::Yellow
    }
}

fn metric_row(
    feed: &str,
    parser: &str,
    view: &SampleView,
    color: Color,
    gain: String,
) -> Row<'static> {
    Row::new([
        Cell::from(feed.to_owned()),
        Cell::from(parser.to_owned()).style(Style::default().fg(color)),
        Cell::from(view.count.to_string()),
        Cell::from(format_ns(view.last)),
        Cell::from(format_ns(view.average)),
        Cell::from(format_ns(view.p50)),
        Cell::from(format_ns(view.p95)),
        Cell::from(format_ns(view.p99)),
        Cell::from(gain).style(Style::default().fg(color).add_modifier(Modifier::BOLD)),
    ])
}

fn format_ns(value: u64) -> String {
    if value >= 1_000_000 {
        format!("{:.2} ms", value as f64 / 1_000_000.0)
    } else if value >= 1_000 {
        format!("{:.2} us", value as f64 / 1_000.0)
    } else {
        format!("{value} ns")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn benchmarks_combined_agg_trade_payload_with_both_parsers() {
        let state = Arc::new(Mutex::new(AppState::default()));
        benchmark_message(
            br#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1672515782136,"s":"BTCUSDT","a":12345,"p":"30000.1","q":"0.01","f":100,"l":105,"T":1672515782136,"m":true}}"#,
            &state,
        );

        let app = state.lock().unwrap_or_else(|error| error.into_inner());
        assert_eq!(app.sonic[Feed::AggTrade.index()].count, 1);
        assert_eq!(app.serde[Feed::AggTrade.index()].count, 1);
        assert_eq!(app.mismatches, 0);
        assert_eq!(app.parser_errors, [0, 0]);
        assert!(app.latest_trade.contains("30000.1"));
    }

    #[test]
    fn benchmarks_combined_one_minute_kline_payload_with_both_parsers() {
        let state = Arc::new(Mutex::new(AppState::default()));
        benchmark_message(
            br#"{"stream":"btcusdt@kline_1m","data":{"e":"kline","E":1672515782136,"s":"BTCUSDT","k":{"t":1672515780000,"T":1672515839999,"s":"BTCUSDT","i":"1m","o":"30000.0","c":"30001.0","h":"30002.0","l":"29999.0","v":"1.5","x":false}}}"#,
            &state,
        );

        let app = state.lock().unwrap_or_else(|error| error.into_inner());
        assert_eq!(app.sonic[Feed::Kline.index()].count, 1);
        assert_eq!(app.serde[Feed::Kline.index()].count, 1);
        assert_eq!(app.mismatches, 0);
        assert_eq!(app.parser_errors, [0, 0]);
        assert!(app.latest_kline.contains("C=30001.0"));
    }
}
