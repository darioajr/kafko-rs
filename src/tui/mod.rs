//! The interactive UI behind `kafko tui`.
//!
//! Two scenes:
//!
//! * topics   — list of topics, `[enter]` to start tailing, `[/]` to filter
//! * messages — live tail of a topic, `[/]` to filter, `[c]` to clear,
//!   `[esc]` to go back

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Result;
use chrono::TimeZone;
use ratatui::crossterm::event::{
    self, DisableMouseCapture, EnableMouseCapture, Event as TermEvent, KeyCode, KeyEvent,
    KeyEventKind, KeyModifiers, MouseEventKind,
};
use ratatui::crossterm::execute;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{List, ListItem, ListState, Paragraph};
use ratatui::{DefaultTerminal, Frame};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::kafka::{Client, ClientOptions, ConsumeOptions, Consumer, Event, Record};

const MAX_RECORDS: usize = 1000;

fn title_style() -> Style {
    Style::new()
        .fg(Color::Indexed(213))
        .add_modifier(Modifier::BOLD)
}
fn faint() -> Style {
    Style::new().add_modifier(Modifier::DIM)
}
fn key_style() -> Style {
    Style::new().fg(Color::Indexed(117))
}
fn error_style() -> Style {
    Style::new().fg(Color::Indexed(196))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TopicItem {
    name: String,
    partitions: usize,
}

enum AppEvent {
    Input(TermEvent),
    Topics(Result<Vec<TopicItem>, String>),
    Record(u64, Record),
    ConsumerError(u64, String),
    ConsumerFatal(u64, String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scene {
    Topics,
    Messages,
}

struct App {
    opts: ClientOptions,
    tx: mpsc::Sender<AppEvent>,
    scene: Scene,
    quit: bool,
    fatal: Option<String>,

    topics: Option<Vec<TopicItem>>,
    topic_filter: String,
    topic_filter_editing: bool,
    list: ListState,

    current_topic: String,
    records: VecDeque<Record>,
    msg_filter: String,
    msg_filter_editing: bool,
    follow: bool,
    scroll_top: usize,
    body_height: usize,
    status: Option<String>,

    session: u64,
    consumer: Option<JoinHandle<()>>,
}

/// Launches the TUI and blocks until the user exits.
pub async fn run(opts: ClientOptions) -> Result<()> {
    // Fail fast on bad options before taking over the terminal.
    Client::new(&opts)?;

    let (tx, mut rx) = mpsc::channel::<AppEvent>(4096);
    let stop = Arc::new(AtomicBool::new(false));
    spawn_input_thread(tx.clone(), stop.clone());
    spawn_topic_loader(opts.clone(), tx.clone());

    let mut terminal = ratatui::init();
    let _ = execute!(std::io::stdout(), EnableMouseCapture);
    let mut app = App::new(opts, tx);
    let res = event_loop(&mut terminal, &mut app, &mut rx).await;
    app.stop_consumer();
    let _ = execute!(std::io::stdout(), DisableMouseCapture);
    ratatui::restore();
    stop.store(true, Ordering::Relaxed);
    res
}

fn spawn_input_thread(tx: mpsc::Sender<AppEvent>, stop: Arc<AtomicBool>) {
    std::thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            match event::poll(Duration::from_millis(100)) {
                Ok(true) => match event::read() {
                    Ok(ev) => {
                        if tx.blocking_send(AppEvent::Input(ev)).is_err() {
                            return;
                        }
                    }
                    Err(_) => return,
                },
                Ok(false) => {}
                Err(_) => return,
            }
        }
    });
}

fn spawn_topic_loader(opts: ClientOptions, tx: mpsc::Sender<AppEvent>) {
    tokio::spawn(async move {
        let res = async {
            let client = Client::new(&opts)?;
            let md = tokio::time::timeout(Duration::from_secs(10), client.list_topics(None))
                .await
                .map_err(|_| anyhow::anyhow!("list topics: timed out"))??;
            Ok::<_, anyhow::Error>(
                md.topics
                    .values()
                    .map(|t| TopicItem {
                        name: t.name.clone(),
                        partitions: t.partitions.len(),
                    })
                    .collect(),
            )
        }
        .await
        .map_err(|e| format!("{e:#}"));
        let _ = tx.send(AppEvent::Topics(res)).await;
    });
}

async fn event_loop(
    terminal: &mut DefaultTerminal,
    app: &mut App,
    rx: &mut mpsc::Receiver<AppEvent>,
) -> Result<()> {
    loop {
        terminal.draw(|f| app.draw(f))?;
        let Some(ev) = rx.recv().await else {
            return Ok(());
        };
        app.handle(ev);
        // Coalesce bursts (busy topics) into a single redraw.
        for _ in 0..1024 {
            match rx.try_recv() {
                Ok(ev) => app.handle(ev),
                Err(_) => break,
            }
        }
        if app.quit {
            return Ok(());
        }
    }
}

impl App {
    fn new(opts: ClientOptions, tx: mpsc::Sender<AppEvent>) -> Self {
        App {
            opts,
            tx,
            scene: Scene::Topics,
            quit: false,
            fatal: None,
            topics: None,
            topic_filter: String::new(),
            topic_filter_editing: false,
            list: ListState::default().with_selected(Some(0)),
            current_topic: String::new(),
            records: VecDeque::new(),
            msg_filter: String::new(),
            msg_filter_editing: false,
            follow: true,
            scroll_top: 0,
            body_height: 20,
            status: None,
            session: 0,
            consumer: None,
        }
    }

    fn visible_topics(&self) -> Vec<&TopicItem> {
        let f = self.topic_filter.to_lowercase();
        self.topics
            .iter()
            .flatten()
            .filter(|t| f.is_empty() || t.name.to_lowercase().contains(&f))
            .collect()
    }

    fn visible_records(&self) -> Vec<&Record> {
        let f = self.msg_filter.as_bytes();
        self.records
            .iter()
            .filter(|r| f.is_empty() || contains(r.value_bytes(), f) || contains(r.key_bytes(), f))
            .collect()
    }

    fn handle(&mut self, ev: AppEvent) {
        match ev {
            AppEvent::Input(TermEvent::Key(k)) if k.kind != KeyEventKind::Release => self.on_key(k),
            AppEvent::Input(TermEvent::Mouse(m)) => match m.kind {
                MouseEventKind::ScrollUp => self.scroll(-3),
                MouseEventKind::ScrollDown => self.scroll(3),
                _ => {}
            },
            AppEvent::Input(_) => {}
            AppEvent::Topics(Ok(items)) => {
                self.topics = Some(items);
                self.list.select(Some(0));
            }
            AppEvent::Topics(Err(e)) => self.fatal = Some(e),
            AppEvent::Record(session, r) if session == self.session => {
                self.records.push_back(r);
                while self.records.len() > MAX_RECORDS {
                    self.records.pop_front();
                }
            }
            AppEvent::ConsumerError(session, e) if session == self.session => {
                self.status = Some(e);
            }
            AppEvent::ConsumerFatal(session, e) if session == self.session => {
                self.fatal = Some(e);
            }
            _ => {} // stale consumer session
        }
    }

    fn on_key(&mut self, k: KeyEvent) {
        if k.code == KeyCode::Char('c') && k.modifiers.contains(KeyModifiers::CONTROL) {
            self.quit = true;
            return;
        }
        if self.fatal.is_some() {
            return; // only ctrl+c leaves the error screen
        }
        match self.scene {
            Scene::Topics => self.on_topics_key(k),
            Scene::Messages => self.on_messages_key(k),
        }
    }

    fn on_topics_key(&mut self, k: KeyEvent) {
        if self.topic_filter_editing {
            match k.code {
                KeyCode::Esc => {
                    self.topic_filter.clear();
                    self.topic_filter_editing = false;
                }
                KeyCode::Enter => self.topic_filter_editing = false,
                KeyCode::Backspace => {
                    self.topic_filter.pop();
                }
                KeyCode::Char(c) => self.topic_filter.push(c),
                _ => {}
            }
            self.list.select(Some(0));
            return;
        }
        let n = self.visible_topics().len();
        let sel = self.list.selected().unwrap_or(0);
        match k.code {
            KeyCode::Char('q') => self.quit = true,
            KeyCode::Char('/') => self.topic_filter_editing = true,
            KeyCode::Esc => {
                self.topic_filter.clear();
                self.list.select(Some(0));
            }
            KeyCode::Up | KeyCode::Char('k') => self.list.select(Some(sel.saturating_sub(1))),
            KeyCode::Down | KeyCode::Char('j') => {
                self.list.select(Some((sel + 1).min(n.saturating_sub(1))))
            }
            KeyCode::PageUp => self.list.select(Some(sel.saturating_sub(10))),
            KeyCode::PageDown => self.list.select(Some((sel + 10).min(n.saturating_sub(1)))),
            KeyCode::Home | KeyCode::Char('g') => self.list.select(Some(0)),
            KeyCode::End | KeyCode::Char('G') => self.list.select(Some(n.saturating_sub(1))),
            KeyCode::Enter => {
                let name = self.visible_topics().get(sel).map(|t| t.name.clone());
                if let Some(name) = name {
                    self.start_consumer(name);
                }
            }
            _ => {}
        }
    }

    fn on_messages_key(&mut self, k: KeyEvent) {
        if self.msg_filter_editing {
            match k.code {
                KeyCode::Esc => {
                    self.msg_filter.clear();
                    self.msg_filter_editing = false;
                }
                KeyCode::Enter => self.msg_filter_editing = false,
                KeyCode::Backspace => {
                    self.msg_filter.pop();
                }
                KeyCode::Char(c) => self.msg_filter.push(c),
                _ => {}
            }
            self.follow = true;
            return;
        }
        match k.code {
            KeyCode::Esc | KeyCode::Char('q') => {
                self.stop_consumer();
                self.scene = Scene::Topics;
            }
            KeyCode::Char('/') => self.msg_filter_editing = true,
            KeyCode::Char('c') => {
                self.records.clear();
                self.follow = true;
            }
            KeyCode::Up | KeyCode::Char('k') => self.scroll(-1),
            KeyCode::Down | KeyCode::Char('j') => self.scroll(1),
            KeyCode::PageUp => self.scroll(-(self.body_height as isize)),
            KeyCode::PageDown => self.scroll(self.body_height as isize),
            KeyCode::Home | KeyCode::Char('g') => {
                self.follow = false;
                self.scroll_top = 0;
            }
            KeyCode::End | KeyCode::Char('G') => self.follow = true,
            _ => {}
        }
    }

    fn scroll(&mut self, delta: isize) {
        if self.scene != Scene::Messages {
            return;
        }
        let total = self.visible_records().len();
        let max_top = total.saturating_sub(self.body_height);
        let top = if self.follow {
            max_top
        } else {
            self.scroll_top.min(max_top)
        };
        let new_top = top.saturating_add_signed(delta).min(max_top);
        self.scroll_top = new_top;
        self.follow = new_top >= max_top;
    }

    fn start_consumer(&mut self, topic: String) {
        self.stop_consumer();
        self.session += 1;
        let session = self.session;
        self.scene = Scene::Messages;
        self.records.clear();
        self.status = None;
        self.follow = true;
        self.current_topic = topic.clone();

        let tx = self.tx.clone();
        let opts = self.opts.clone();
        self.consumer = Some(tokio::spawn(async move {
            let consumer = Consumer::connect(
                &opts,
                ConsumeOptions {
                    topics: vec![topic],
                    ..Default::default()
                },
            )
            .await;
            let mut consumer = match consumer {
                Ok(c) => c,
                Err(e) => {
                    let _ = tx
                        .send(AppEvent::ConsumerFatal(session, format!("{e:#}")))
                        .await;
                    return;
                }
            };
            loop {
                for ev in consumer.poll().await {
                    let msg = match ev {
                        Event::Record(r) => AppEvent::Record(session, r),
                        Event::Error(e) => AppEvent::ConsumerError(session, format!("{e:#}")),
                    };
                    if tx.send(msg).await.is_err() {
                        return;
                    }
                }
            }
        }));
    }

    fn stop_consumer(&mut self) {
        if let Some(h) = self.consumer.take() {
            h.abort();
        }
        self.session += 1;
    }

    fn draw(&mut self, f: &mut Frame) {
        let area = f.area();
        if let Some(err) = &self.fatal {
            let p = Paragraph::new(vec![
                Line::styled(format!("error: {err}"), error_style()),
                Line::raw(""),
                Line::raw("press ctrl+c to exit"),
            ]);
            f.render_widget(p, area);
            return;
        }
        match self.scene {
            Scene::Topics => self.draw_topics(f, area),
            Scene::Messages => self.draw_messages(f, area),
        }
    }

    fn draw_topics(&mut self, f: &mut Frame, area: Rect) {
        let [title, list_title, body, status, footer] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Length(2),
            Constraint::Min(1),
            Constraint::Length(1),
            Constraint::Length(1),
        ])
        .areas(area);

        f.render_widget(
            Paragraph::new(Span::styled("kafko-rs", title_style())),
            title,
        );
        let heading = if self.topic_filter_editing || !self.topic_filter.is_empty() {
            Line::from(vec![
                Span::raw("/ "),
                Span::raw(self.topic_filter.clone()),
                Span::styled(if self.topic_filter_editing { "█" } else { "" }, faint()),
            ])
        } else {
            Line::from(Span::styled(
                " kafko — topics ",
                Style::new().fg(Color::Indexed(230)).bg(Color::Indexed(62)),
            ))
        };
        f.render_widget(Paragraph::new(heading), list_title);

        let visible = self.visible_topics();
        let total = self.topics.as_ref().map_or(0, Vec::len);
        let items: Vec<ListItem> = visible
            .iter()
            .map(|t| {
                ListItem::new(vec![
                    Line::raw(t.name.clone()),
                    Line::styled(format!("{} partitions", t.partitions), faint()),
                    Line::raw(""),
                ])
            })
            .collect();
        let status_text = match &self.topics {
            None => "loading topics…".to_string(),
            Some(_) if self.topic_filter.is_empty() => format!("{total} topics"),
            Some(_) => format!("{} of {total} topics", visible.len()),
        };
        let list = List::new(items)
            .highlight_style(Style::new().fg(Color::Indexed(213)))
            .highlight_symbol("│ ")
            .repeat_highlight_symbol(true);
        f.render_stateful_widget(list, body, &mut self.list);
        f.render_widget(Paragraph::new(Span::styled(status_text, faint())), status);
        f.render_widget(
            Paragraph::new(Span::styled(
                "[enter] tail topic   [/] filter   [q] quit",
                faint(),
            )),
            footer,
        );
    }

    fn draw_messages(&mut self, f: &mut Frame, area: Rect) {
        let [header, body, footer] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(1),
            Constraint::Length(1),
        ])
        .areas(area);
        self.body_height = usize::from(body.height).max(1);

        f.render_widget(
            Paragraph::new(Line::from(vec![
                Span::styled(format!("kafko-rs · {}", self.current_topic), title_style()),
                Span::raw("  "),
                Span::styled(format!("({} messages)", self.records.len()), faint()),
            ])),
            header,
        );

        let visible = self.visible_records();
        let max_top = visible.len().saturating_sub(self.body_height);
        let top = if self.follow {
            max_top
        } else {
            self.scroll_top.min(max_top)
        };
        let lines: Vec<Line> = visible
            .iter()
            .skip(top)
            .take(self.body_height)
            .map(|r| record_line(r))
            .collect();
        f.render_widget(Paragraph::new(lines), body);

        let footer_line = if self.msg_filter_editing {
            Line::from(vec![
                Span::raw("/ "),
                Span::raw(self.msg_filter.clone()),
                Span::styled("█", faint()),
            ])
        } else {
            let mut spans = vec![Span::styled(
                "[esc] back   [/] filter   [c] clear   [q] quit",
                faint(),
            )];
            if !self.msg_filter.is_empty() {
                spans.push(Span::styled(
                    format!("  filter={}", self.msg_filter),
                    faint(),
                ));
            }
            if !self.follow {
                spans.push(Span::styled("  [end] follow", faint()));
            }
            if let Some(s) = &self.status {
                spans.push(Span::styled(format!("  {s}"), error_style()));
            }
            Line::from(spans)
        };
        f.render_widget(Paragraph::new(footer_line), footer);
    }
}

fn record_line(r: &Record) -> Line<'static> {
    let ts = chrono::Local
        .timestamp_millis_opt(r.timestamp)
        .single()
        .map(|t| t.format("%H:%M:%S%.3f").to_string())
        .unwrap_or_else(|| "--:--:--.---".into());
    let mut spans = vec![
        Span::styled(
            format!("[{}/{}@{} {ts}]", r.topic, r.partition, r.offset),
            faint(),
        ),
        Span::raw(" "),
    ];
    if !r.key_bytes().is_empty() {
        spans.push(Span::styled(printable(r.key_bytes()), key_style()));
        spans.push(Span::raw(" "));
    }
    spans.push(Span::raw(printable(r.value_bytes())));
    Line::from(spans)
}

/// Makes bytes safe for a single terminal line.
fn printable(b: &[u8]) -> String {
    let s = String::from_utf8_lossy(b);
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push('\u{fffd}'),
            c => out.push(c),
        }
    }
    out
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    needle.is_empty()
        || (needle.len() <= haystack.len() && haystack.windows(needle.len()).any(|w| w == needle))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn app() -> App {
        let (tx, _rx) = mpsc::channel(1);
        let mut a = App::new(ClientOptions::default(), tx);
        a.topics = Some(vec![
            TopicItem {
                name: "orders".into(),
                partitions: 3,
            },
            TopicItem {
                name: "payments".into(),
                partitions: 1,
            },
        ]);
        a
    }

    #[test]
    fn topic_filter() {
        let mut a = app();
        a.topic_filter = "PAY".into();
        let v = a.visible_topics();
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].name, "payments");
    }

    #[test]
    fn record_filter_and_cap() {
        let mut a = app();
        a.scene = Scene::Messages;
        for i in 0..(MAX_RECORDS + 5) {
            a.handle(AppEvent::Record(
                a.session,
                Record {
                    offset: i as i64,
                    value: Some(format!("v{i}").into_bytes().into()),
                    ..Default::default()
                },
            ));
        }
        assert_eq!(a.records.len(), MAX_RECORDS);
        assert_eq!(a.records.front().unwrap().offset, 5);
        a.msg_filter = "v1004".into();
        assert_eq!(a.visible_records().len(), 1);
    }

    #[test]
    fn stale_session_ignored() {
        let mut a = app();
        let old = a.session;
        a.session += 1;
        a.handle(AppEvent::Record(old, Record::default()));
        assert!(a.records.is_empty());
    }

    #[test]
    fn printable_escapes() {
        assert_eq!(printable(b"a\nb\tc\x01"), "a\\nb\\tc\u{fffd}");
    }
}
