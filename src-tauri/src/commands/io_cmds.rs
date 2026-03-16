use crate::service::DataService;
use crate::state::{AppState, FilterCache, SessionState};
use polars::prelude::*;
use serde_json::json;

pub use crate::filter::ensure_filter_job;
pub use crate::filter::{apply_filters, build_filter_expr, Filter, FilterOperator};

// Re-export indexing and conversion types for backward compatibility
pub use crate::conversion::create_csv_frame;
pub use crate::indexing::{
    advance_records_from_offset, estimate_row_count, is_fast_scan_supported, MultiSliceCursor,
    SYNC_INDEX_THRESHOLD,
};

use std::time::Instant;
use tauri::{Emitter, State};
use tracing::{info, warn};

use crate::file_open::{determine_indexing_strategy, try_attach_parquet_cache, IndexingStrategy};
use crate::worker::{spawn_and_monitor_conversion, spawn_and_monitor_indexing};

use super::*;

pub async fn open_file(
    path: String,
    has_header: bool,
    state: State<'_, AppState>,
    app: tauri::AppHandle,
) -> Result<usize, String> {
    info!("Opening file with has_header={}", has_header); // path is already captured by instrument

    {
        info!("Step 0: Acquiring WRITE lock to clear session...");
        let t_lock = Instant::now();
        let old_session = {
            let mut guard = state.session.write();
            let elapsed_lock = t_lock.elapsed();
            if elapsed_lock.as_millis() > 50 {
                warn!(elapsed = ?elapsed_lock, "Slow session write lock acquisition in open_file");
            } else {
                info!(elapsed = ?elapsed_lock, "Acquired session write lock");
            }

            if let Some(_s) = guard.as_ref() {
                // Signal cancellation (implicit via Drop now)
            }
            guard.take()
        };

        if let Some(old_session) = old_session {
            let t_drop = Instant::now();
            drop(old_session);
            info!(elapsed = ?t_drop.elapsed(), "Old session dropped");
        }
    }

    let start = std::time::Instant::now();

    // 1. Prepare Context (Delegated to helper)
    let ctx = crate::file_open::prepare_file_context(path.clone(), has_header, &app)?;

    // 2. Prepare Session State from Context
    let mut session = SessionState {
        file_path: ctx.path,
        file_size: ctx.file_size,
        total_rows: ctx.estimated_rows,
        delimiter: ctx.delimiter,
        row_index: vec![(0, 0)],
        active_frame: ctx.active_frame,
        active_schema: ctx.active_schema,
        parquet_frame: None,
        parquet_schema: None,
        parquet_path: None,
        using_parquet: false,
        indexing_task: None,
        conversion_task: None,
        is_indexing: false,
        is_converting: false,
        safe_mode: true,
        detected_encoding: ctx.encoding_label.clone(),
        header_byte_width: ctx.header_byte_width,
        num_columns: ctx.num_columns,
        filter_cache: FilterCache::default(),
        mmap: Some(ctx.mmap.clone()),
        id: crate::file_open::generate_session_id(),
        active_filter_job: None,
        filter_index: None,
        parquet_column_stats: std::collections::HashMap::new(),
        csv_column_stats: std::collections::HashMap::new(),
        bad_row_count: 0,
        bad_rows: vec![],
        has_header, // Use user provided value
        enable_quoting: true,
    };

    // 3. Setup local vars for indexing logic
    // We need these locally for the next block
    let read_path = ctx.read_path;
    let logical_file_size = ctx.logical_file_size;
    let delimiter = ctx.delimiter;
    let mmap_arc = ctx.mmap.clone();
    let encoding = ctx.encoding_label.clone();
    let detected_label = encoding.clone();

    // Original Estimated Rows
    let estimated_rows = ctx.estimated_rows;

    // 5. Indexing Decision
    let mut final_row_count = estimated_rows;
    let parquet_path_buf = crate::cache::get_parquet_path(&path);
    let parquet_exists = parquet_path_buf
        .as_ref()
        .map(|p| p.exists())
        .unwrap_or(false);

    let idx_strategy = determine_indexing_strategy(
        logical_file_size,
        &detected_label,
        parquet_exists,
        SYNC_INDEX_THRESHOLD,
    );

    let mut emit_indexing_finished: Option<usize> = None;
    let mut spawn_bg_indexing = false;

    match idx_strategy {
        IndexingStrategy::Sync => {
            let t_sync = Instant::now();
            let (total_rows, index) = crate::service::DataService::compute_row_count_and_index(
                read_path.clone(),
                delimiter,
            )
            .await?;
            info!(elapsed = ?t_sync.elapsed(), "Synchronous numeric indexing complete");
            session.total_rows = total_rows;
            session.row_index = index;
            final_row_count = total_rows;
            emit_indexing_finished = Some(total_rows);
        }
        IndexingStrategy::Background => {
            session.is_indexing = true;
            spawn_bg_indexing = true;
        }
        IndexingStrategy::Skip => {
            session.is_indexing = false;
            emit_indexing_finished = Some(estimated_rows);
        }
    }

    // 6. Parquet Cache Attachment
    let mut emit_cache_attached: Option<String> = None;
    let mut trigger_conversion = false;

    // Try to attach existing Parquet cache
    let attach_res = try_attach_parquet_cache(&path).await;

    // Validate cache header consistency
    let mut cache_valid = true;
    if let Some(cached_hh) = attach_res.has_header {
        if cached_hh != has_header {
            info!(
                "Cache invalid: User requested has_header={} but cache has {}",
                has_header, cached_hh
            );
            cache_valid = false;
        }
    }

    if attach_res.attached && cache_valid {
        if let (Some(frame), Some(schema), Some(rows), Some(p_path)) = (
            attach_res.frame,
            attach_res.schema,
            attach_res.row_count,
            attach_res.parquet_path,
        ) {
            info!(rows, "Attached Parquet cache with exact row count");
            session.parquet_frame = Some(frame);
            session.parquet_schema = Some(schema.clone());
            session.parquet_path = Some(p_path.clone());
            session.using_parquet = true;
            session.parquet_column_stats.clear();
            session.csv_column_stats.clear();

            // Restore persistent toggle state if available
            if let Some(eq) = attach_res.enable_quoting {
                session.enable_quoting = eq;
                info!("Restored persistence: enable_quoting = {}", eq);
            }
            if let Some(hh) = attach_res.has_header {
                info!("Restored persistence: has_header = {}", hh);
            }

            // Use exact row count from Parquet
            session.total_rows = rows;
            final_row_count = rows;

            // Disable Safe Mode since we have typed data
            session.safe_mode = false;

            emit_cache_attached = Some(p_path);
            emit_indexing_finished = Some(rows); // Update UI with exact count
            session.is_indexing = false;
        }
    } else {
        // Cache missing or corrupted (helper handled deletion)
        // If we got a path back but attached=false, it means we should convert.
        if let Some(p) = attach_res.parquet_path {
            trigger_conversion = true;
            session.parquet_path = None;
            info!(path = %p, "Parquet cache missing or corrupted (scheduled for conversion)");
        } else {
            // Path resolution failed
            trigger_conversion = true;
        }
    }

    // 7. Commit State
    let current_enable_quoting = session.enable_quoting;
    let session_id = session.id.clone(); // Capture ID before move
    {
        info!("is_converting = {}", session.is_converting);
        *state.session.write() = Some(session);
        info!("Committed session to state.");
    }

    // 8. Emit Events
    let events = crate::service::Events(app.clone());
    if let Some(rows) = emit_indexing_finished {
        events.indexing_finished(rows);
    }
    if let Some(ref cache_path) = emit_cache_attached {
        events.conversion_finished(cache_path);
        events.engine_switched("parquet");
    }

    // Spawn workers
    // Sequential: indexing completes before conversion starts
    if spawn_bg_indexing {
        let mut rx = spawn_and_monitor_indexing(
            state.inner().clone(),
            app.clone(),
            read_path.clone(),
            delimiter,
            current_enable_quoting,
            true,
        );

        if trigger_conversion {
            info!("Sequencing: Waiting for Indexing to finish before starting Conversion...");
            let state_clone = state.inner().clone();
            let app_clone = app.clone();
            let path_clone = path.clone();
            let encoding_clone = detected_label.clone();
            let mmap_clone = mmap_arc.clone();
            let has_header_clone = has_header; // Capture user's header selection

            tauri::async_runtime::spawn(async move {
                // Wait for indexing to complete (value becomes Some)
                let _ = rx.changed().await;

                // Check if session is still valid
                {
                    let guard = state_clone.session.read();
                    if let Some(current_session) = guard.as_ref() {
                        if current_session.id != session_id {
                            info!("Sequencing: Session changed (User switched file), aborting stale conversion start.");
                            return;
                        }
                    } else {
                        info!("Sequencing: Session dropped, aborting stale conversion start.");
                        return;
                    }
                }

                info!("Sequencing: Indexing finished. Starting Conversion now.");

                // Extract IndexResult from the receiver
                let index_res = rx.borrow().clone();
                let sparse_index = if let Some(Ok(res)) = index_res {
                    Some(res.sparse_index)
                } else {
                    None
                };

                spawn_and_monitor_conversion(
                    state_clone,
                    app_clone,
                    path_clone,
                    delimiter,
                    has_header_clone,
                    encoding_clone,
                    current_enable_quoting,
                    mmap_clone,
                    sparse_index,
                );
            });
        }
    } else if trigger_conversion {
        // Only Conversion needed (e.g. Indexing Skipped or Sync)
        spawn_and_monitor_conversion(
            state.inner().clone(),
            app.clone(),
            path.clone(),
            delimiter,
            has_header,
            detected_label,
            current_enable_quoting,
            mmap_arc.clone(),
            None,
        );
    }

    info!(elapsed = ?start.elapsed(), "Opened in Safe Mode - Success");
    let _ = app.emit(
        "file-status",
        json!({
            "safeMode": true,
            "enable_quoting": current_enable_quoting
        }),
    );

    Ok(final_row_count)
}

/// Fetches the first ~100 rows directly from the file head.
/// This command does NOT require the index to be ready - it reads the mmap directly.
/// Used by the frontend to pre-populate the grid before mounting VirtualGrid.
pub async fn get_initial_rows(state: State<'_, AppState>) -> Result<String, String> {
    let state_clone = state.inner().clone();

    crate::service::DataService::run_blocking("get_initial_rows", move || {
        let (mmap_arc, delimiter, has_header) = {
            let guard = state_clone.session.read();
            let session = guard.as_ref().ok_or("No session")?;
            let mmap = session.mmap.as_ref().ok_or("No mmap")?.clone();
            (mmap, session.delimiter, session.has_header)
        };

        // Take up to 1MB (generous for 100 rows)
        let limit_bytes = 1024 * 1024;
        let len = std::cmp::min(mmap_arc.len(), limit_bytes);
        let slice = &mmap_arc[..len];

        // Find valid cut-off (newline) to avoid parser errors on partial lines
        let cut_len = if len < mmap_arc.len() {
            slice
                .iter()
                .rposition(|&b| b == b'\n')
                .map(|i| i + 1)
                .unwrap_or(len)
        } else {
            len
        };
        let valid_slice = &slice[..cut_len];

        let cursor = std::io::Cursor::new(valid_slice);

        // Force ALL columns to String type by setting infer_schema_length to 0
        // This avoids schema inference errors on mixed-type columns (e.g., postcodes "B1 3AW")
        let df = CsvReadOptions::default()
            .with_has_header(has_header)
            .with_parse_options(CsvParseOptions::default().with_separator(delimiter))
            .with_infer_schema_length(Some(0)) // 0 = no inference, all columns become String
            .into_reader_with_file_handle(cursor)
            .finish()
            .map_err(|e: PolarsError| e.to_string())?;

        // Slice to 100
        let mut small_df = df.head(Some(100));

        df_page_to_json(&mut small_df)
    })
    .await
}

pub fn get_file_size(state: State<AppState>) -> Result<u64, String> {
    crate::service::DataService::with_session_read(state.inner(), |session| Ok(session.file_size))
}

pub async fn set_enable_quoting(
    enable: bool,
    state: State<'_, AppState>,
    app: tauri::AppHandle,
) -> Result<bool, String> {
    info!(
        enable,
        "Setting quote handling preference: {}",
        if enable {
            "Standard CSV (quoting enabled)"
        } else {
            "Ignore Quotes (no quoting)"
        }
    );

    let (path, delimiter, encoding, mmap_arc, has_header, session_id) =
        DataService::with_session_write(state.inner(), |session| {
            // Optimistic check removed to ensure idempotency and self-healing state
            // if session.enable_quoting == enable { ... }

            session.enable_quoting = enable;
            session.is_indexing = true;
            session.is_converting = true;

            // Reset state for re-processing
            session.filter_cache.clear_all();
            session.csv_column_stats.clear();
            session.parquet_column_stats.clear();
            session.bad_row_count = 0;
            session.bad_rows.clear();

            // Invalidate detected types - data interpretation has changed
            session.safe_mode = true;

            session.parquet_frame = None;
            session.parquet_schema = None;
            session.using_parquet = false;
            session.row_index.clear();
            session.row_index.push((0, 0));
            session.total_rows = 0;

            let encoding = session.detected_encoding.clone();
            // We need the mmap to spawn conversion
            let mmap = session.mmap.clone().ok_or("No mmap available")?;

            // Rotate session ID to invalidate prior tasks
            let new_id = crate::file_open::generate_session_id();
            session.id = new_id.clone();

            Ok((
                session.file_path.clone(),
                session.delimiter,
                encoding,
                mmap,
                session.has_header,
                new_id,
            ))
        })?;

    // Emit status to update UI toggle state
    let _ = app.emit(
        "file-status",
        json!({
            "safeMode": true,
            "enable_quoting": enable
        }),
    );

    let _ = app.emit("indexing-started", ());
    let _ = app.emit("conversion-started", ());

    // 2. Spawn Indexing Task (Monitoring logic returns receiver)
    let mut rx = crate::worker::spawn_and_monitor_indexing(
        state.inner().clone(),
        app.clone(),
        path.clone(),
        delimiter,
        enable,
        has_header,
    );

    // 3. Queue Conversion Task (Sequential: Wait for Indexing)
    info!("Sequencing: Waiting for Indexing to finish before starting Conversion (Toggle Mode)...");
    let state_clone = state.inner().clone();
    let app_clone = app.clone();
    let path_clone = path.clone();
    let encoding_clone = encoding.clone();
    let mmap_clone = mmap_arc.clone();

    tauri::async_runtime::spawn(async move {
        // Wait for indexing to complete
        // Guard against race where indexing finishes before we even get here
        if rx.borrow().is_none() {
            let _ = rx.changed().await;
        }

        // Check if session is still valid
        {
            let guard = state_clone.session.read();
            if let Some(current_session) = guard.as_ref() {
                if current_session.id != session_id {
                    info!("Sequencing: Session changed (Toggle Mode), aborting stale conversion start.");
                    return;
                }
            } else {
                info!("Sequencing: Session dropped, aborting stale conversion start.");
                return;
            }
        }

        info!("Sequencing: Indexing finished. Starting Conversion now (Toggle Mode).");

        // Extract IndexResult from receiver
        let index_res = rx.borrow().clone();
        let sparse_index = if let Some(Ok(res)) = index_res {
            Some(res.sparse_index)
        } else {
            None
        };

        crate::worker::spawn_and_monitor_conversion(
            state_clone,
            app_clone,
            path_clone,
            delimiter,
            has_header,
            encoding_clone,
            enable,
            mmap_clone,
            sparse_index,
        );
    });

    Ok(true)
}
pub async fn open_file_dialog(app: tauri::AppHandle) -> Result<Option<String>, String> {
    use tauri_plugin_dialog::DialogExt;

    let file = app
        .dialog()
        .file()
        .add_filter("CSV/TSV", &["csv", "tsv", "txt"])
        .blocking_pick_file();

    match file {
        Some(path) => Ok(Some(path.to_string())),
        None => Ok(None),
    }
}
