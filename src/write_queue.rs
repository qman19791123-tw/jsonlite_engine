//! 有界寫隊列 + 單 Writer 線程 + Group Commit。
//!
//! 所有 HTTP 寫請求先進有界容器（命令數 + 位元組雙上限），由唯一 writer 線程
//! 按優先級/FIFO 成批執行：同一批只做一次 WAL fsync 與一次 Tantivy commit，
//! 隊列滿時立即拒絕（不阻塞、不丟棄），並提供完整生命週期與指標。

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::mpsc::{self, SyncSender};
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::errors::EngineError;
use crate::store::{BatchOp, JsonEngineStore};
use crate::value::Value;

#[derive(Clone, Debug)]
pub struct WriteQueueConfig {
    pub max_commands: usize,
    pub max_bytes: usize,
    pub batch_max: usize,
    pub batch_window_ms: u64,
    pub submit_timeout_ms: u64,
}

impl Default for WriteQueueConfig {
    fn default() -> Self {
        WriteQueueConfig {
            max_commands: 1024,
            max_bytes: 32 * 1024 * 1024,
            batch_max: 200,
            batch_window_ms: 3,
            submit_timeout_ms: 5000,
        }
    }
}

impl WriteQueueConfig {
    fn normalized(mut self) -> Self {
        self.max_commands = self.max_commands.clamp(1, 100_000);
        self.max_bytes = self.max_bytes.clamp(1024, 1024 * 1024 * 1024);
        self.batch_max = self.batch_max.clamp(1, self.max_commands);
        self.batch_window_ms = self.batch_window_ms.min(1000);
        self.submit_timeout_ms = self.submit_timeout_ms.clamp(50, 120_000);
        self
    }
}

#[derive(Debug)]
pub enum SubmitError {
    Full { max_commands: usize, max_bytes: usize },
    Timeout { timeout_ms: u64 },
    Closed,
}

impl fmt::Display for SubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SubmitError::Full {
                max_commands,
                max_bytes,
            } => write!(
                f,
                "寫隊列已滿（上限 {max_commands} 條 / {max_bytes} bytes），請稍後重試"
            ),
            SubmitError::Timeout { timeout_ms } => {
                write!(f, "寫入排隊逾時（{timeout_ms} ms），請稍後重試")
            }
            SubmitError::Closed => write!(f, "寫隊列已關閉"),
        }
    }
}

pub enum WriteCommand {
    Insert { table: String, document: Value },
    Update { table: String, id: String, changes: Value },
    Delete { table: String, id: String },
    Import { table: String, items: Vec<Value> },
    Batch { ops: Vec<BatchOp> },
}

impl WriteCommand {
    fn payload_bytes(&self) -> usize {
        let (value, meta_len) = match self {
            WriteCommand::Insert { table, document } => (document.to_json(), table.len()),
            WriteCommand::Update { table, changes, .. } => (changes.to_json(), table.len() + 32),
            WriteCommand::Delete { table, .. } => return table.len() + 64,
            WriteCommand::Import { table, items } => (Value::Array(items.clone()).to_json(), table.len()),
            WriteCommand::Batch { ops } => {
                let mut total = 256usize;
                for op in ops {
                    total += match op {
                        BatchOp::Insert { table, document } => table.len() + document.to_json().to_string().len() + 128,
                        BatchOp::Update { table, changes, .. } => table.len() + changes.to_json().to_string().len() + 128,
                        BatchOp::Delete { table, .. } => table.len() + 96,
                    };
                }
                return total;
            }
        };
        serde_json::to_vec(&value).map(|v| v.len()).unwrap_or(0) + meta_len + 128
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WritePriority {
    High = 0,
    Normal = 1,
    Low = 2,
}

impl WritePriority {
    pub fn parse(value: Option<&str>) -> WritePriority {
        match value.map(|v| v.trim().to_lowercase()).as_deref() {
            Some("high") => WritePriority::High,
            Some("low") => WritePriority::Low,
            _ => WritePriority::Normal,
        }
    }
    fn lane(self) -> usize {
        self as usize
    }
}

pub type WriteOutcome = Result<(u16, Value), EngineError>;

struct QueuedCommand {
    bytes: usize,
    command: WriteCommand,
    reply: SyncSender<WriteOutcome>,
    enqueued_at: Instant,
}

#[derive(Default)]
struct QueueState {
    lanes: [VecDeque<QueuedCommand>; 3],
    commands: usize,
    bytes: usize,
    closed: bool,
    worker_waiting: bool,
}

#[derive(Default)]
struct Metrics {
    accepted: AtomicU64,
    rejected_full: AtomicU64,
    rejected_bytes: AtomicU64,
    timeouts: AtomicU64,
    processed: AtomicU64,
    failed: AtomicU64,
    conflicts: AtomicU64,
    batches: AtomicU64,
    max_batch_size: AtomicU64,
    queued_wait_ms_total: AtomicU64,
    batch_exec_ms_total: AtomicU64,
}

pub struct WriteQueue {
    inner: Arc<QueueShared>,
}

struct QueueShared {
    config: WriteQueueConfig,
    state: Mutex<QueueState>,
    cond: Condvar,
    metrics: Metrics,
    closed: AtomicBool,
}

impl WriteQueue {
    pub fn start(store: JsonEngineStore, config: WriteQueueConfig) -> WriteQueue {
        let config = config.normalized();
        let shared = Arc::new(QueueShared {
            config,
            state: Mutex::new(QueueState::default()),
            cond: Condvar::new(),
            metrics: Metrics::default(),
            closed: AtomicBool::new(false),
        });
        let worker_shared = Arc::clone(&shared);
        thread::Builder::new()
            .name("jsonlite-write-worker".to_string())
            .spawn(move || worker_loop(store, worker_shared))
            .expect("啟動寫隊列 worker 失敗");
        WriteQueue { inner: shared }
    }

    pub fn config(&self) -> &WriteQueueConfig {
        &self.inner.config
    }

    pub fn submit(&self, command: WriteCommand, priority: WritePriority) -> Result<WriteOutcome, SubmitError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(SubmitError::Closed);
        }
        let bytes = command.payload_bytes();
        let (tx, rx) = mpsc::sync_channel(1);
        {
            let mut state = self.inner.state.lock();
            if state.closed {
                return Err(SubmitError::Closed);
            }
            if state.commands >= self.inner.config.max_commands {
                drop(state);
                self.inner.metrics.rejected_full.fetch_add(1, Ordering::Relaxed);
                return Err(SubmitError::Full {
                    max_commands: self.inner.config.max_commands,
                    max_bytes: self.inner.config.max_bytes,
                });
            }
            if state.bytes.saturating_add(bytes) > self.inner.config.max_bytes {
                drop(state);
                self.inner.metrics.rejected_bytes.fetch_add(1, Ordering::Relaxed);
                return Err(SubmitError::Full {
                    max_commands: self.inner.config.max_commands,
                    max_bytes: self.inner.config.max_bytes,
                });
            }
            state.commands += 1;
            state.bytes += bytes;
            state.lanes[priority.lane()].push_back(QueuedCommand {
                bytes,
                command,
                reply: tx,
                enqueued_at: Instant::now(),
            });
            self.inner.metrics.accepted.fetch_add(1, Ordering::Relaxed);
            self.inner.cond.notify_one();
        }
        let timeout = Duration::from_millis(self.inner.config.submit_timeout_ms);
        match rx.recv_timeout(timeout) {
            Ok(outcome) => {
                if let Err(EngineError::Conflict(_)) = &outcome {
                    self.inner.metrics.conflicts.fetch_add(1, Ordering::Relaxed);
                }
                Ok(outcome)
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.inner.metrics.timeouts.fetch_add(1, Ordering::Relaxed);
                Err(SubmitError::Timeout {
                    timeout_ms: self.inner.config.submit_timeout_ms,
                })
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(SubmitError::Closed),
        }
    }

    pub fn stats(&self) -> Value {
        let state = self.inner.state.lock();
        let queued_commands = state.commands as u64;
        let queued_bytes = state.bytes as u64;
        let lanes = [
            state.lanes[0].len() as u64,
            state.lanes[1].len() as u64,
            state.lanes[2].len() as u64,
        ];
        drop(state);
        let m = &self.inner.metrics;
        let processed = m.processed.load(Ordering::Relaxed);
        let avg_wait = if processed > 0 {
            m.queued_wait_ms_total.load(Ordering::Relaxed) / processed
        } else {
            0
        };
        let batches = m.batches.load(Ordering::Relaxed);
        let avg_batch_exec = if batches > 0 {
            m.batch_exec_ms_total.load(Ordering::Relaxed) / batches
        } else {
            0
        };
        Value::Object(vec![
            ("maxCommands".to_string(), Value::Int(self.inner.config.max_commands as i128)),
            ("maxBytes".to_string(), Value::Int(self.inner.config.max_bytes as i128)),
            ("batchMax".to_string(), Value::Int(self.inner.config.batch_max as i128)),
            ("batchWindowMs".to_string(), Value::Int(self.inner.config.batch_window_ms as i128)),
            ("submitTimeoutMs".to_string(), Value::Int(self.inner.config.submit_timeout_ms as i128)),
            ("queuedCommands".to_string(), Value::Int(queued_commands as i128)),
            ("queuedBytes".to_string(), Value::Int(queued_bytes as i128)),
            (
                "lanes".to_string(),
                Value::Object(vec![
                    ("high".to_string(), Value::Int(lanes[0] as i128)),
                    ("normal".to_string(), Value::Int(lanes[1] as i128)),
                    ("low".to_string(), Value::Int(lanes[2] as i128)),
                ]),
            ),
            ("accepted".to_string(), Value::Int(m.accepted.load(Ordering::Relaxed) as i128)),
            ("processed".to_string(), Value::Int(processed as i128)),
            ("failed".to_string(), Value::Int(m.failed.load(Ordering::Relaxed) as i128)),
            ("conflicts".to_string(), Value::Int(m.conflicts.load(Ordering::Relaxed) as i128)),
            ("batches".to_string(), Value::Int(batches as i128)),
            (
                "maxBatchSizeObserved".to_string(),
                Value::Int(m.max_batch_size.load(Ordering::Relaxed) as i128),
            ),
            ("rejectedFull".to_string(), Value::Int(m.rejected_full.load(Ordering::Relaxed) as i128)),
            ("rejectedBytes".to_string(), Value::Int(m.rejected_bytes.load(Ordering::Relaxed) as i128)),
            ("timeouts".to_string(), Value::Int(m.timeouts.load(Ordering::Relaxed) as i128)),
            ("avgWaitMs".to_string(), Value::Int(avg_wait as i128)),
            ("avgBatchExecMs".to_string(), Value::Int(avg_batch_exec as i128)),
        ])
    }

    pub fn try_close(&self) {
        let mut state = self.inner.state.lock();
        state.closed = true;
        self.inner.closed.store(true, Ordering::Release);
        self.inner.cond.notify_all();
    }
}

fn worker_loop(store: JsonEngineStore, shared: Arc<QueueShared>) {
    loop {
        let batch = collect_batch(&shared);
        if batch.is_empty() {
            let mut state = shared.state.lock();
            if state.closed {
                return;
            }
            state.worker_waiting = true;
            shared.cond.wait(&mut state);
            state.worker_waiting = false;
            continue;
        }
        execute_batch(&store, &shared, batch);
    }
}

fn pop_one(state: &mut QueueState) -> Option<QueuedCommand> {
    for lane in 0..3 {
        if let Some(item) = state.lanes[lane].pop_front() {
            state.commands = state.commands.saturating_sub(1);
            state.bytes = state.bytes.saturating_sub(item.bytes);
            return Some(item);
        }
    }
    None
}

fn collect_batch(shared: &QueueShared) -> Vec<QueuedCommand> {
    let config = &shared.config;
    let mut batch: Vec<QueuedCommand> = Vec::new();
    let deadline = Instant::now() + Duration::from_millis(config.batch_window_ms);
    let mut state = shared.state.lock();
    loop {
        while batch.len() < config.batch_max {
            match pop_one(&mut state) {
                Some(item) => batch.push(item),
                None => break,
            }
        }
        if batch.len() >= config.batch_max {
            break;
        }
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        if state.closed && state.commands == 0 {
            break;
        }
        shared.cond.wait_for(&mut state, deadline - now);
    }
    batch
}

fn execute_command(store: &JsonEngineStore, command: WriteCommand) -> WriteOutcome {
    match command {
        WriteCommand::Insert { table, document } => {
            let created = store.insert(&table, document)?;
            Ok((201, ok_value(created)))
        }
        WriteCommand::Update { table, id, changes } => match store.update(&table, &id, changes)? {
            Some(document) => Ok((200, ok_value(document))),
            None => Ok((404, fail_value(format!("记录不存在：{id}")))),
        },
        WriteCommand::Delete { table, id } => {
            let deleted = store.delete(&table, &id)?;
            let mut pairs = Vec::new();
            pairs.push(("deleted".to_string(), Value::Bool(deleted)));
            Ok((200, ok_value(Value::Object(pairs))))
        }
        WriteCommand::Import { table, items } => {
            let mut imported = 0usize;
            for item in items {
                if !item.is_object() {
                    return Err(EngineError::Validation("导入记录必须是对象".into()));
                }
                store.insert(&table, item)?;
                imported += 1;
            }
            Ok((
                200,
                ok_value(Value::Object(vec![(
                    "imported".to_string(),
                    Value::Int(imported as i128),
                )])),
            ))
        }
        WriteCommand::Batch { ops } => {
            let results = store.apply_batch(&ops)?;
            let count = results.len() as i128;
            Ok((
                200,
                ok_value(Value::Object(vec![
                    ("count".to_string(), Value::Int(count)),
                    ("results".to_string(), Value::Array(results)),
                ])),
            ))
        }
    }
}

fn ok_value(data: Value) -> Value {
    Value::Object(vec![
        ("ok".to_string(), Value::Bool(true)),
        ("data".to_string(), data),
    ])
}

fn fail_value(message: impl Into<String>) -> Value {
    Value::Object(vec![
        ("ok".to_string(), Value::Bool(false)),
        ("error".to_string(), Value::Str(message.into())),
    ])
}

fn execute_batch(store: &JsonEngineStore, shared: &QueueShared, mut batch: Vec<QueuedCommand>) {
    let started = Instant::now();
    let batch_len = batch.len() as u64;
    shared
        .metrics
        .max_batch_size
        .fetch_max(batch_len, Ordering::Relaxed);

    store.engine().set_defer_sync(true);
    let mut results: Vec<WriteOutcome> = Vec::with_capacity(batch.len());
    let mut replies: Vec<SyncSender<WriteOutcome>> = Vec::with_capacity(batch.len());
    let mut wait_sum: u64 = 0;
    for item in batch.drain(..) {
        let waited = item.enqueued_at.elapsed().as_millis() as u64;
        wait_sum += waited;
        if waited > shared.config.submit_timeout_ms {
            // 呼叫端已逾時離開：不再執行已過期的命令，避免「回逾時但稍後仍寫入」
            results.push(Err(EngineError::Transaction("寫入排隊逾時，已取消執行".into())));
        } else {
            results.push(execute_command(store, item.command));
        }
        replies.push(item.reply);
    }
    let sync_result = store.engine().sync();
    store.engine().set_defer_sync(false);
    let _ = store.commit_search();

    if let Err(error) = sync_result {
        for outcome in results.iter_mut() {
            if outcome.is_ok() {
                *outcome = Err(EngineError::Internal(format!("WAL 同步失敗：{error}")));
            }
        }
    }

    let mut failed = 0u64;
    for (reply, outcome) in replies.into_iter().zip(results.into_iter()) {
        if outcome.is_err() {
            failed += 1;
        }
        let _ = reply.send(outcome);
    }
    let metrics = &shared.metrics;
    metrics.processed.fetch_add(batch_len, Ordering::Relaxed);
    metrics.failed.fetch_add(failed, Ordering::Relaxed);
    metrics.batches.fetch_add(1, Ordering::Relaxed);
    metrics
        .queued_wait_ms_total
        .fetch_add(wait_sum, Ordering::Relaxed);
    metrics
        .batch_exec_ms_total
        .fetch_add(started.elapsed().as_millis() as u64, Ordering::Relaxed);
}
