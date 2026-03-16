//! Shared generic task handle for background operations.
//!
//! Implements the "Isolated Task Pattern" where dropping the handle
//! signals cancellation to the background thread.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::watch;

/// A generic task handle that cancels the background work when dropped.
///
/// - Holds the `Receiver` for results.
/// - Holds the `CancellationToken` (Arc<AtomicBool>) shared with the worker.
/// - Holds the `JoinHandle` to abort the task if needed.
pub struct TaskHandle<T: Send + 'static> {
    pub id: uuid::Uuid,
    pub receiver: watch::Receiver<Option<T>>,
    pub token: Arc<AtomicBool>,
    pub thread: Option<tauri::async_runtime::JoinHandle<()>>,
}

impl<T: Send + 'static> TaskHandle<T> {
    pub fn new(
        receiver: watch::Receiver<Option<T>>,
        token: Arc<AtomicBool>,
        thread: tauri::async_runtime::JoinHandle<()>,
    ) -> Self {
        Self {
            id: uuid::Uuid::new_v4(),
            receiver,
            token,
            thread: Some(thread),
        }
    }
}

impl<T: Send + 'static> Drop for TaskHandle<T> {
    fn drop(&mut self) {
        // 1. Signal cancellation flag (soft cancel)
        self.token.store(true, Ordering::Relaxed);
        // 2. Abort the Tokio task (hard cancel)
        if let Some(handle) = self.thread.take() {
            handle.abort();
        }
    }
}
