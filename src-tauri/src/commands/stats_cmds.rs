use crate::service::DataService;
use crate::state::AppState;
use polars::prelude::*;

pub use crate::filter::ensure_filter_job;
pub use crate::filter::{apply_filters, build_filter_expr, Filter, FilterOperator};

// Re-export indexing and conversion types for backward compatibility
pub use crate::conversion::create_csv_frame;
pub use crate::indexing::{
    advance_records_from_offset, estimate_row_count, is_fast_scan_supported, MultiSliceCursor,
    SYNC_INDEX_THRESHOLD,
};

use tauri::State;
use tracing::{info, warn};

use crate::parquet_stats::ColumnStats;
pub async fn detect_types(
    state: State<'_, AppState>,
    app: tauri::AppHandle,
) -> Result<String, String> {
    // Delegate to types module for maintainability
    // Prefer parquet engine if available by using active_data()
    let (
        active_lf,
        active_schema,
        is_indexing,
        is_converting,
        engine_label,
        parquet_ready,
        parquet_path,
    ) = {
        let guard = state.session.read();
        let session = guard.as_ref().ok_or("No file loaded")?;
        let ad = session.active_data()?;
        let engine_label = match ad.engine {
            crate::state::Engine::Parquet => "parquet",
            crate::state::Engine::Csv => "csv",
        };
        let parquet_ready = session.parquet_frame.is_some() && session.parquet_schema.is_some();
        let parquet_path = session.parquet_path.clone();
        (
            ad.lf.clone(),
            ad.schema.clone(),
            session.is_indexing,
            session.is_converting,
            engine_label,
            parquet_ready,
            parquet_path,
        )
    };

    info!(
        engine = engine_label,
        "detect_types: using active engine for sampling"
    );

    if is_indexing {
        return Err("Cannot detect types while indexing is in progress. Please wait for indexing to complete.".to_string());
    }
    if is_converting {
        info!("I am converting to parquet");
        return Err("Cannot detect types while Parquet conversion is in progress. Please wait for conversion to complete.".to_string());
    }

    // Require Parquet to be attached for a fast and stable sampling path.
    // If Parquet isn't ready yet, instruct the UI to wait (button should remain disabled).
    if engine_label == "csv" && !parquet_ready {
        return Err(
            "Detect Types is only available after the initial Parquet conversion finishes."
                .to_string(),
        );
    }

    let opts = crate::types::DetectOpts {
        enable_bool: false,
        enable_int: true,
        enable_float: true,
        enable_date: true,
        sample_rows: Some(100_000),
    };

    let (new_lf, new_schema, typed_count): (LazyFrame, Schema, usize) =
        crate::service::DataService::run_blocking("detect_types", move || {
            let sample_rows = opts.sample_rows.unwrap_or(2000);

            // Construct optimized sample_lf directly from Parquet file if available
            let sample_lf = if let Some(path) = parquet_path {
                LazyFrame::scan_parquet(
                    path,
                    ScanArgsParquet {
                        n_rows: Some(sample_rows),
                        ..Default::default()
                    },
                )
                .map_err(|e| format!("Failed to scan parquet for sampling: {}", e))?
            } else {
                active_lf.clone().limit(sample_rows as u32)
            };

            let res =
                crate::types::detect_types_selective(active_lf, sample_lf, &active_schema, &opts)
                    .map_err(|e| format!("Type detection failed: {}", e));
            res
        })
        .await?;

    // 3. Update Session State
    let new_lf_clone = new_lf.clone();
    let new_schema_clone = new_schema.clone();
    let update_result = DataService::with_session_write(state.inner(), move |session| {
        session.safe_mode = false;
        // Update the active frame with the typed LazyFrame (lazy casts applied)
        session.active_frame = Some(new_lf_clone.clone());
        session.active_schema = Some(new_schema_clone.clone());
        session.filter_cache.clear_all();
        session.active_filter_job = None;

        // Clear stats caches so sidebar fetches fresh stats
        session.parquet_column_stats.clear();
        session.csv_column_stats.clear();

        // Also update parquet_frame so filtering uses Parquet
        if session.parquet_frame.is_some() {
            session.parquet_frame = Some(new_lf_clone);
            session.parquet_schema = Some(new_schema_clone);
        }
        Ok(())
    });

    if let Err(e) = update_result {
        warn!("Failed to update session state after type detection: {}", e);
        return Err(format!(
            "Type detection succeeded but state update failed: {}",
            e
        ));
    }
    info!(
        "Type detection complete. Types will be applied lazily at query time (no Parquet rewrite)."
    );

    info!(
        typed_columns = typed_count,
        "detect_types: selective casting complete"
    );
    {
        let events = crate::service::Events(app.clone());
        events.file_status_safe_mode(false);
    }
    Ok("Types detected with selective per-column casting".to_string())
}

pub async fn get_column_stats(
    col_name: String,
    state: State<'_, AppState>,
) -> Result<ColumnStats, String> {
    // 1) Check cache and prepare context via unified engine access
    let (engine, total_rows, dtype_enum, lf_opt) = {
        let guard = state.session.read();
        let session = guard.as_ref().ok_or("No file loaded")?;
        let active = session.active_data()?;

        // Cache lookup by engine
        match active.engine {
            crate::state::Engine::Parquet => {
                if let Some(hit) = session.parquet_column_stats.get(&col_name) {
                    return Ok(hit.clone());
                }
            }
            crate::state::Engine::Csv => {
                if let Some(hit) = session.csv_column_stats.get(&col_name) {
                    return Ok(hit.clone());
                }
            }
        }

        let dtype = active
            .schema
            .get(&col_name)
            .cloned()
            .unwrap_or(DataType::String);

        // Parquet metadata fast path when applicable
        if active.engine == crate::state::Engine::Parquet {
            if let Some(ref path) = active.path {
                info!("Attempting Parquet metadata read for: {}", col_name);
                if let Ok(Some(meta_stats)) =
                    crate::parquet_stats::read_column_stats(path, &col_name)
                {
                    info!("Hit Parquet Metadata for stats!");

                    let dtype_str = dtype.to_string();
                    let is_numeric = crate::util::is_numeric_dtype(&dtype);

                    if let Some(dc) = meta_stats.distinct_count {
                        return Ok(ColumnStats {
                            min: meta_stats.min,
                            max: meta_stats.max,
                            null_count: meta_stats.null_count,
                            unique_estimate: dc as u32,
                            dtype: dtype_str,
                            is_numeric,
                        });
                    } else {
                        // Missing unique count in metadata; compute uniques only from LF
                        let unique_estimate = crate::parquet_stats::compute_unique_count(
                            active.lf.clone(),
                            &col_name,
                        )
                        .unwrap_or(0);

                        return Ok(ColumnStats {
                            min: meta_stats.min,
                            max: meta_stats.max,
                            null_count: meta_stats.null_count,
                            unique_estimate,
                            dtype: dtype_str,
                            is_numeric,
                        });
                    }
                } else {
                    warn!("Parquet metadata read failed or incomplete. Falling back to Scan.");
                }
            }
        }

        (
            active.engine,
            session.total_rows,
            dtype,
            Some(active.lf.clone()),
        )
    };

    let dtype_str = dtype_enum.to_string();
    let is_numeric = crate::util::is_numeric_dtype(&dtype_enum);

    let lf = lf_opt.ok_or("No active frame")?;
    let col_for_query = col_name.clone();

    // 2) Compute min/max/nulls with pushdown-friendly query, then uniques separately
    let stats = DataService::run_blocking("get_column_stats", move || {
        crate::parquet_stats::compute_lf_stats(
            lf,
            &col_for_query,
            total_rows,
            dtype_str,
            is_numeric,
        )
    })
    .await?;

    // Store into cache
    let col_clone = col_name.clone();
    let stats_clone = stats.clone();
    let _ = DataService::with_session_write(state.inner(), move |session| {
        session
            .stats_cache_mut(engine)
            .insert(col_clone, stats_clone);
        Ok(())
    });

    Ok(stats)
}

pub async fn get_bad_row_count(state: State<'_, AppState>) -> Result<usize, String> {
    let guard = state.session.read();
    if let Some(session) = guard.as_ref() {
        Ok(session.bad_row_count)
    } else {
        Ok(0)
    }
}

pub async fn get_bad_rows(
    start: usize,
    limit: usize,
    state: State<'_, AppState>,
) -> Result<Vec<crate::state::QuarantinedRow>, String> {
    info!(start, limit, "get_bad_rows called");
    let guard = state.session.read();
    if let Some(session) = guard.as_ref() {
        info!(
            bad_rows_len = session.bad_rows.len(),
            bad_row_count = session.bad_row_count,
            "get_bad_rows: session state"
        );
        let limit = limit.min(1000); // Enforce reasonable cap
        let end = std::cmp::min(start + limit, session.bad_rows.len());
        if start < session.bad_rows.len() {
            let rows = session.bad_rows[start..end].to_vec();
            info!(returning = rows.len(), "get_bad_rows: returning rows");
            Ok(rows)
        } else {
            info!("get_bad_rows: start >= bad_rows.len(), returning empty");
            Ok(vec![])
        }
    } else {
        info!("get_bad_rows: no session");
        Ok(vec![])
    }
}
