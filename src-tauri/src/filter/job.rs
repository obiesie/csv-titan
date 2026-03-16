//! Background filter job management
//!
//! Handles spawning and coordinating background filter computation tasks using
//! the "Isolated Task" pattern (Drop-triggered cancellation).

use super::{apply_filters, extract_matching_row_ids, Filter, FilterIndex};
use crate::service::DataService;
use crate::state::{AppState, FilterCache};
use crate::util::{paginate, PREVIEW_LIMIT, ROW_ID_COLUMN};
use polars::prelude::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tauri::State;
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::task::TaskHandle;



/// Result of a filter job: (count, preview_df, filter_index)
pub type FilterJobResult = (usize, Option<DataFrame>, Option<FilterIndex>);

/// Start a new filter job as an isolated background task.
///
/// This is a PURE FUNCTION. It does not know about AppState or Sessions.
/// It takes data inputs and returns a handle.
///
/// The job builds:
/// 1. A preview DataFrame (first 1M rows) for immediate display
/// 2. A FilterIndex (ALL matching row IDs) for fast deep pagination
pub fn spawn_filter_job(
    lf: LazyFrame,
    filters: Vec<Filter>,
    schema: Schema,
    filter_key: String,
) -> TaskHandle<FilterJobResult> {
    let (tx, rx) = watch::channel(None);
    let token = Arc::new(AtomicBool::new(false));

    let token_clone = token.clone();
    let filters_clone = filters.clone();

    // Spawn detached task
    let handle = tauri::async_runtime::spawn(async move {
        let result = DataService::run_blocking("filter_job_task", move || {
            // 1. Check Cancellation Start
            if token_clone.load(Ordering::Relaxed) {
                return Err("Cancelled".to_string());
            }

            info!("Filter Task: Starting (will build preview + filter index)");

            // Clone lf for later use (we need it twice)
            let lf_for_preview = lf.clone();

            // 2. Apply Filters FIRST (before adding row index)
            let filtered_lf = apply_filters(lf.clone(), &filters_clone, &schema);

            // Build filter index: collect all matching row IDs
            // Uses _row_id column (original CSV line numbers) when available.
            info!("Filter Task: Building filter index (all matching row IDs)...");
            let index_start = std::time::Instant::now();

            let matching_rows =
                extract_matching_row_ids(lf.clone(), filtered_lf.clone(), &filters_clone, &schema)
                    .map_err(|e| e.to_string())?;

            let total_count = matching_rows.len();

            let filter_index = FilterIndex {
                filter_key,
                matching_rows: Arc::new(matching_rows),
                count: total_count,
            };

            info!(
                "Filter Task: Filter index built ({} rows) in {:?}",
                total_count,
                index_start.elapsed()
            );

            let preview_df = if total_count > 0 {
                // Re-apply filters (without row index) to get preview with all columns
                // Sort by _row_id to restore original CSV order
                let preview_lf = apply_filters(lf_for_preview, &filters_clone, &schema)
                    .sort([ROW_ID_COLUMN], SortMultipleOptions::default());
                let df = paginate(preview_lf, 0, PREVIEW_LIMIT as u32)
                    .collect()
                    .map_err(|e| e.to_string())?;

                Some(df)
            } else {
                None
            };

            // Check cancellation
            if token_clone.load(Ordering::Relaxed) {
                return Err("Cancelled".to_string());
            }

            Ok((total_count, preview_df, Some(filter_index)))
        })
        .await;

        // Send Result if not cancelled
        match result {
            Ok((count, preview, filter_index)) => {
                info!("Filter Task: Finished ({} rows, index ready)", count);
                let _ = tx.send(Some((count, preview, filter_index)));
            }
            Err(e) => {
                if e != "Cancelled" {
                    error!("Filter Task Failed: {}", e);
                } else {
                    warn!("Filter Task Cancelled");
                }
            }
        }
    });

    TaskHandle::new(rx, token, handle)
}

/// Ensure a filter job is running for the given filters.
/// Returns a receiver to wait for the result.
pub fn ensure_filter_job(
    state: &State<'_, AppState>,
    filters: Vec<Filter>,
) -> Result<tokio::sync::watch::Receiver<Option<FilterJobResult>>, String> {
    let mut guard = state.session.write();
    let session = guard.as_mut().ok_or("No file loaded")?;

    let filter_key = FilterCache::make_key(&filters);

    // 1. Check if existing job matches
    if let Some(job) = &session.active_filter_job {
        let existing_key = FilterCache::make_key(&job.filters);

        if existing_key == filter_key {
            info!("Filter Job: Reusing existing job");
            return Ok(job.handle.receiver.clone());
        }
    }

    // 2. Spawn new job
    info!("Filter Job: Spawning new task");
    let active_data = session.active_data()?;
    let handle = spawn_filter_job(
        active_data.lf,
        filters.clone(),
        active_data.schema,
        filter_key,
    );
    let receiver = handle.receiver.clone();

    // 3. Store in session (DROPS OLD JOB -> TRIGGERS CANCELLATION)
    session.active_filter_job = Some(crate::state::ActiveFilterJob {
        id: uuid::Uuid::new_v4().to_string(), // Just for debug/tracking
        filters,
        handle,
    });

    Ok(receiver)
}
