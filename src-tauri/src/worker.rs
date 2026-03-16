//! Background workers for indexing and conversion.
//!
//! Replaces ad-hoc thread loops with "Isolated Task Pattern".
//! Workers are pure functions spawning tasks that communicate via `TaskHandle`.

use crate::conversion::{convert_to_parquet_sync, ParquetResult};
use crate::indexing::{smart_indexing, IndexResult};
use crate::state::AppState;
use crate::task::TaskHandle;
use crate::util::ROW_ID_COLUMN;
use memmap2::Mmap;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tauri::AppHandle;
use tauri::Emitter;
use tokio::sync::watch;
use tracing::{error, info, warn};

/// Spawn a background task to index the CSV file.
///
/// Returns a `TaskHandle` that provides the result via a channel.
/// Dropping the handle cancels the task.
pub fn spawn_indexing_task(
    path: String,
    delimiter: u8,
    enable_quoting: bool,
    has_header: bool,
    app: AppHandle,
) -> TaskHandle<Result<IndexResult, String>> {
    let (tx, rx) = watch::channel(None);
    let token = Arc::new(AtomicBool::new(false));
    let token_clone = token.clone();

    // Constant for consistency
    const CHUNK_SIZE: usize = 10 * 1024 * 1024;

    let handle = tauri::async_runtime::spawn(async move {
        // Emit start event immediately
        let _ = app.emit("indexing-started", ());

        let res = crate::service::DataService::run_blocking("indexing_task", move || {
            if token_clone.load(Ordering::Relaxed) {
                return Err("Cancelled".to_string());
            }

            match smart_indexing(
                &path,
                CHUNK_SIZE,
                delimiter,
                enable_quoting,
                has_header,
                Some(&token_clone),
            ) {
                Ok((rows, index)) => {
                    // Check cancellation one last time
                    if token_clone.load(Ordering::Relaxed) {
                        return Err("Cancelled".to_string());
                    }
                    Ok(IndexResult {
                        total_rows: rows,
                        sparse_index: index,
                    })
                }
                Err(e) => Err(e.to_string()),
            }
        })
        .await;

        match &res {
            Ok(idx_res) => {
                let _ = app.emit(
                    "indexing-finished",
                    serde_json::json!({ "rows": idx_res.total_rows, "enable_quoting": enable_quoting }),
                );
                let _ = tx.send(Some(res));
            }
            Err(e) => {
                if e == "Cancelled" {
                    warn!("Indexing cancelled");
                } else {
                    error!("Indexing failed: {}", e);
                    let _ = app.emit("indexing-error", e);
                }
                // Send error result so consumer knows
                let _ = tx.send(Some(res));
            }
        }
    });

    TaskHandle::new(rx, token, handle)
}

/// Spawn a background task to convert CSV to Parquet.
///
/// Returns a `TaskHandle` that provides the result via a channel.
/// Dropping the handle cancels the task.
pub fn spawn_conversion_task(
    path: String,
    delimiter: u8,
    has_header: bool,
    encoding: String,
    enable_quoting: bool,
    mmap: Arc<Mmap>,
    app: AppHandle,
    sparse_index: Option<Vec<(usize, u64)>>,
) -> TaskHandle<Result<ParquetResult, String>> {
    let (tx, rx) = watch::channel(None);
    let token = Arc::new(AtomicBool::new(false));
    let token_clone = token.clone();

    let parquet_path_opt =
        crate::cache::get_parquet_path(&path).map(|p| p.to_string_lossy().to_string());

    let handle = tauri::async_runtime::spawn(async move {
        let _ = app.emit("conversion-started", ());

        let parquet_path = match parquet_path_opt {
            Some(p) => p,
            None => {
                error!("Converter: could not get cache path");
                let _ = tx.send(Some(Err("Could not get cache path".to_string())));
                return;
            }
        };

        // Adapter closure for the existing sync function signature
        let cancel_fn = {
            let t = token_clone.clone();
            move || t.load(Ordering::Relaxed)
        };

        let app_for_conversion = app.clone();
        let res = crate::service::DataService::run_blocking("conversion_task", move || {
            if token_clone.load(Ordering::Relaxed) {
                return Err("Cancelled".to_string());
            }

            convert_to_parquet_sync(
                &path,
                &parquet_path,
                delimiter,
                has_header,
                &encoding,
                enable_quoting,
                &mmap,
                &app_for_conversion,
                sparse_index,
                cancel_fn,
            )
        })
        .await;

        match &res {
            Ok(parq_res) => {
                let _ = app.emit(
                    "conversion-finished",
                    serde_json::json!({
                        "path": parq_res.parquet_path,
                        "bad_row_count": parq_res.bad_row_count,
                        "rowCount": parq_res.row_count,
                        "enable_quoting": parq_res.enable_quoting,
                        "fallback": parq_res.fallback_used
                    }),
                );
                // The task result is now properly typed
                let _ = tx.send(Some(Ok(parq_res.clone())));
            }
            Err(e) => {
                let _ = app.emit(
                    "conversion-finished",
                    crate::conversion::ConversionProgressPayload {
                        percent: 0,
                        message: format!("Failed: {}", e),
                        enable_quoting: None,
                    },
                );
                let _ = tx.send(Some(Err(e.clone())));
            }
        }
    });

    TaskHandle::new(rx, token, handle)
}

/// Spawns an indexing task AND a monitor thread that updates the session state.
pub fn spawn_and_monitor_indexing(
    state: AppState,
    app: AppHandle,
    path: String,
    delimiter: u8,
    enable_quoting: bool,
    has_header: bool,
) -> tokio::sync::watch::Receiver<Option<Result<crate::indexing::IndexResult, String>>> {
    info!("Spawning isolated indexing task...");
    let task_handle = spawn_indexing_task(path, delimiter, enable_quoting, has_header, app);
    let rx = task_handle.receiver.clone();

    // Store handle in session
    {
        let mut guard = state.session.write();
        if let Some(session) = guard.as_mut() {
            session.indexing_task = Some(task_handle);
            session.is_indexing = true;
        }
    }

    // Spawn Monitor
    let state_clone = state.clone();

    // Capture ID to verify identity
    let task_id = {
        let guard = state_clone.session.read();
        guard
            .as_ref()
            .and_then(|s| s.indexing_task.as_ref())
            .map(|t| t.id)
    };

    if let Some(my_id) = task_id {
        tauri::async_runtime::spawn(async move {
            let mut rx = {
                let guard = state_clone.session.read();
                match guard.as_ref().and_then(|s| s.indexing_task.as_ref()) {
                    Some(h) if h.id == my_id => h.receiver.clone(),
                    _ => return, // Task already replaced
                }
            };

            let process_result = |res: Result<crate::indexing::IndexResult, String>| {
                let mut guard = state_clone.session.write();
                if let Some(session) = guard.as_mut() {
                    if session.indexing_task.as_ref().map(|t| t.id) == Some(my_id) {
                        match res {
                            Ok(index_res) => {
                                session.total_rows = index_res.total_rows;
                                session.row_index = index_res.sparse_index;
                            }
                            Err(e) => {
                                warn!("Indexing task returned error: {}", e);
                            }
                        }
                        session.is_indexing = false;
                    } else {
                        warn!("Ignoring stale indexing result (task replaced)");
                    }
                }
            };

            if let Some(res) = rx.borrow().clone() {
                process_result(res);
                return;
            }

            match rx.changed().await {
                Ok(()) => {
                    if let Some(res) = rx.borrow().clone() {
                        process_result(res);
                    }
                }
                Err(_) => {
                    let mut guard = state_clone.session.write();
                    if let Some(session) = guard.as_mut() {
                        if session.indexing_task.as_ref().map(|t| t.id) == Some(my_id) {
                            error!("Indexing task disconnected unexpectedly");
                            session.is_indexing = false;
                        }
                    }
                }
            }
        });
    }

    rx
}

/// Spawns a conversion task AND a monitor thread that updates the session state.
pub fn spawn_and_monitor_conversion(
    state: AppState,
    app: AppHandle,
    path: String,
    delimiter: u8,
    has_header: bool,
    encoding: String,
    enable_quoting: bool,
    mmap: Arc<Mmap>,
    sparse_index: Option<Vec<(usize, u64)>>,
) {
    info!("Spawning isolated conversion task...");
    let app_for_monitor = app.clone();
    let task_handle = spawn_conversion_task(
        path,
        delimiter,
        has_header,
        encoding,
        enable_quoting,
        mmap,
        app,
        sparse_index,
    );

    // Store handle in session
    {
        let mut guard = state.session.write();
        if let Some(session) = guard.as_mut() {
            session.conversion_task = Some(task_handle);
            session.is_converting = true;
        }
    }

    // Spawn Monitor
    let state_clone = state.clone();
    let task_id = {
        let guard = state_clone.session.read();
        guard
            .as_ref()
            .and_then(|s| s.conversion_task.as_ref())
            .map(|t| t.id)
    };

    if let Some(my_id) = task_id {
        let app_monitor = app_for_monitor; // Move into scope for async block
        tauri::async_runtime::spawn(async move {
            let mut rx = {
                let guard = state_clone.session.read();
                match guard.as_ref().and_then(|s| s.conversion_task.as_ref()) {
                    Some(h) if h.id == my_id => h.receiver.clone(),
                    _ => return,
                }
            };

            let process_result = |res: Result<crate::conversion::ParquetResult, String>| {
                let final_bad_row_count;
                {
                    let mut guard = state_clone.session.write();
                    if let Some(session) = guard.as_mut() {
                        if session.conversion_task.as_ref().map(|t| t.id) == Some(my_id) {
                            match res {
                                Ok(parq_res) => {
                                    session.parquet_path =
                                        Some(parq_res.parquet_path.to_string_lossy().to_string());
                                    session.parquet_frame = Some(parq_res.frame);
                                    session.parquet_schema = Some(parq_res.schema.clone());
                                    // Always update bad rows with the latest conversion result
                                    // This result is authoritative for the current file state
                                    session.bad_row_count = parq_res.bad_row_count;
                                    session.bad_rows = parq_res.bad_rows;
                                    session.total_rows = parq_res.row_count;
                                    session.header_byte_width = parq_res.data_start_offset; // Store header offset for random access
                                    session.using_parquet = true;

                                    // Store Parquet creation state
                                    session.num_columns = parq_res
                                        .schema
                                        .iter_names()
                                        .filter(|n| n.as_str() != ROW_ID_COLUMN)
                                        .count();

                                    if parq_res.fallback_used {
                                        session.enable_quoting = false;
                                        info!("Forced session to NoQuote due to fallback");
                                    }

                                    // Emit completion event
                                    let _ = app_monitor.emit(
                                        "conversion-finished",
                                        serde_json::json!({
                                            "path": parq_res.parquet_path.to_string_lossy(),
                                            "rowCount": parq_res.row_count,
                                            "fallback": parq_res.fallback_used,
                                            "enable_quoting": parq_res.enable_quoting,
                                            "message": "Success"
                                        }),
                                    );
                                }
                                Err(e) => {
                                    if e != "Cancelled" {
                                        error!("Conversion failed: {}", e);
                                        // Emit failure so UI stops spinner
                                        let _ = app_monitor.emit(
                                            "conversion-finished",
                                            serde_json::json!({
                                                "message": format!("Failed: {}", e)
                                            }),
                                        );
                                    }
                                }
                            }
                            session.is_converting = false;
                            final_bad_row_count = session.bad_row_count;
                        } else {
                            warn!("Ignoring stale conversion result (task replaced)");
                            final_bad_row_count = 0;
                        }
                    } else {
                        final_bad_row_count = 0;
                    }
                } // release write lock

                // Emit event AFTER session is updated so frontend gets correct count
                info!(final_bad_row_count, "Emitting bad-rows-updated event");
                let _ = app_monitor.emit("bad-rows-updated", final_bad_row_count);
            };

            if let Some(res) = rx.borrow().clone() {
                process_result(res);
                return;
            }

            match rx.changed().await {
                Ok(()) => {
                    if let Some(res) = rx.borrow().clone() {
                        process_result(res);
                    }
                }
                Err(_) => {
                    let mut guard = state_clone.session.write();
                    if let Some(session) = guard.as_mut() {
                        if session.conversion_task.as_ref().map(|t| t.id) == Some(my_id) {
                            error!("Conversion task disconnected unexpectedly");
                            session.is_converting = false;
                        }
                    }
                }
            }
        });
    }
}
