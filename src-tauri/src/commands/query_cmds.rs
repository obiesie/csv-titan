use crate::service::DataService;
use crate::state::{get_active_data, AppState};

use crate::filter::{apply_filters, ensure_filter_job, Filter};

use crate::util::{paginate, project_columns, CACHE_ROW_LIMIT, PREVIEW_LIMIT, ROW_ID_COLUMN};

use std::time::Instant;
use tauri::State;
use tracing::{error, info};

use super::*;
pub fn get_columns(state: State<AppState>) -> Result<Vec<String>, String> {
    crate::service::DataService::with_session_read(state.inner(), |session| {
        // Prefer the active engine (Parquet if available)
        let ad = session.active_data()?;
        // Filter out internal _row_id column
        let names: Vec<String> = ad
            .schema
            .iter_names()
            .map(|s| s.to_string())
            .filter(|s| s != ROW_ID_COLUMN)
            .collect();
        Ok(names)
    })
}

pub async fn get_rows(
    start: u32,
    limit: u32,
    filters: Vec<Filter>,
    columns: Option<Vec<String>>,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let _t0 = Instant::now();

    // No filters -> check engine type for optimal path
    if filters.is_empty() {
        // Check if Parquet engine is ready (much faster for random access)
        let use_parquet = {
            let guard = state.session.read();
            guard
                .as_ref()
                .map(|s| s.parquet_frame.is_some() && s.parquet_schema.is_some())
                .unwrap_or(false)
        };

        if use_parquet {
            // Parquet path (columnar = fast random access)
            let active = get_active_data(state.inner())?;
            let lf = active.lf;
            let columns_clone = columns.clone();

            let handle = DataService::run_blocking("get_rows_parquet", move || {
                let active_lf = project_columns(lf, &columns_clone);
                let mut df = paginate(active_lf, start, limit)
                    .collect()
                    .map_err(|e: polars::error::PolarsError| e.to_string())?;
                df_page_to_json(&mut df)
            })
            .await;

            info!(elapsed = ?_t0.elapsed(), "get_rows finished (Parquet)");
            return handle;
        }
    }

    // Check RAM cache
    {
        let guard = state.session.read();
        if let Some(session) = guard.as_ref() {
            let current_key = crate::state::FilterCache::make_key(&filters);
            if let Some(json) = session.filter_cache.get_cached_json(
                &current_key,
                start,
                limit,
                columns.as_deref(),
            )? {
                // Cache hit
                info!("Hit Filter Cache! Key: {}", current_key);
                info!(elapsed = ?_t0.elapsed(), "get_rows finished (Cache)");
                return Ok(json);
            } else {
                info!("Cache MISS for Key: {}", current_key);
            }
        }
    }

    // Check if a filter job is already running for these filters
    if let Ok(mut rx) = ensure_filter_job(&state, filters.clone()) {
        use tokio::time::{timeout, Duration};
        info!(start, limit, "Checking filter job for pagination...");
        if rx.borrow().is_none() {
            let wait_res = timeout(Duration::from_secs(120), rx.changed()).await; // 120s for large files
            if wait_res.is_err() {
                info!("Timed out waiting for filter job");
            } else {
                info!("Filter job signaled change/completion");
            }
        }
        if let Some((_count, Some(df), filter_index_opt)) = rx.borrow().as_ref() {
            // Store filter index if available (for deep pagination)
            if let Some(fi) = filter_index_opt {
                let fi_clone = fi.clone();
                let _ = crate::service::DataService::with_session_write(
                    state.inner(),
                    move |session| {
                        session.filter_index = Some(fi_clone);
                        Ok(())
                    },
                );
            }

            let start_usize = start as usize;
            let end_usize = start_usize + limit as usize;
            // Only use cached result if it has enough rows for this request OR if it contains the entire dataset
            let is_complete_result = df.height() < PREVIEW_LIMIT;

            if end_usize <= df.height() || is_complete_result {
                info!(
                    start,
                    limit,
                    df_height = df.height(),
                    "Hit Active Job Result!"
                );
                let mut sliced = df.slice(start as i64, limit as usize);
                // Apply projection if requested
                if let Some(cols) = &columns {
                    if !cols.is_empty() {
                        let col_refs: Vec<&str> = cols.iter().map(|s| s.as_str()).collect();
                        if let Ok(projected) = sliced.select(col_refs) {
                            sliced = projected;
                        }
                    }
                }
                let _ = sliced.drop_in_place("atlas_row_id"); // Ensure internal ID doesn't leak
                let json = df_page_to_json(&mut sliced)?;
                info!(elapsed = ?_t0.elapsed(), "get_rows finished (Job Result)");
                return Ok(json);
            } else {
                info!(
                    start,
                    limit,
                    df_height = df.height(),
                    "Cached result too small for this page"
                );
            }
        }
    }

    // Filter index path (fast deep pagination)
    let filter_key = crate::state::FilterCache::make_key(&filters);
    let index_row_ids: Option<Vec<u64>> = {
        let guard = state.session.read();
        if let Some(session) = guard.as_ref() {
            if let Some(ref index) = session.filter_index {
                if index.matches_key(&filter_key) {
                    // Get the specific row IDs for this page
                    index
                        .get_page_row_ids(start as usize, limit as usize)
                        .map(|ids| ids.to_vec())
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        }
    };

    if let Some(row_ids) = index_row_ids {
        // FAST PATH: Use sparse index for O(1) random access to CSV
        info!(start, limit, num_ids = row_ids.len(), "Using filter index for sparse fetch");

        let (mmap, sparse_index, delimiter, header_byte_width, num_columns, headers) = {
            let guard = state.session.read();
            let session = guard.as_ref().ok_or("No file loaded")?;
            let mmap = session.mmap.clone().ok_or("No mmap available")?;
            let sparse_index = session.row_index.clone();
            let delimiter = session.delimiter;
            let header_byte_width = session.header_byte_width;
            let num_columns = session.num_columns;

            // Use CSV schema headers for sparse index reads
            let csv_schema = session
                .active_schema
                .as_ref()
                .ok_or("No CSV schema loaded")?;
            let mut headers: Vec<String> = csv_schema.iter_names().map(|s| s.to_string()).collect();

            // Pad headers if CSV has more columns than schema
            while headers.len() < num_columns {
                headers.push(format!("Column_{}", headers.len()));
            }

            (
                mmap,
                sparse_index,
                delimiter,
                header_byte_width,
                num_columns,
                headers,
            )
        };

        let columns_clone = columns.clone();

        let handle = DataService::run_blocking("get_rows_sparse", move || {
            let rows = crate::indexing::random_access::fetch_rows_by_ids(
                &mmap,
                &sparse_index,
                &row_ids,
                delimiter,
                header_byte_width,
                num_columns,
            );

            // Convert to JSON
            let mut json_output = Vec::with_capacity(4096);
            json_output.push(b'[');

            for (row_idx, row) in rows.iter().enumerate() {
                if row_idx > 0 {
                    json_output.push(b',');
                }
                json_output.push(b'{');

                let mut first_col = true;
                for (col_idx, value) in row.iter().enumerate() {
                    // Check if column should be included
                    let header = headers.get(col_idx);
                    let should_include = if let Some(cols) = &columns_clone {
                        header.map(|h| cols.contains(h)).unwrap_or(false)
                    } else {
                        true
                    };

                    if should_include {
                        if let Some(h) = header {
                            if !first_col {
                                json_output.push(b',');
                            }
                            first_col = false;

                            // Write key
                            let key_json =
                                serde_json::to_string(h).unwrap_or_else(|_| format!("\"{}\"", h));
                            json_output.extend_from_slice(key_json.as_bytes());
                            json_output.push(b':');
                            // Write value
                            let val_json = serde_json::to_string(value)
                                .unwrap_or_else(|_| format!("\"{}\"", value));
                            json_output.extend_from_slice(val_json.as_bytes());
                        }
                    }
                }

                json_output.push(b'}');
            }

            json_output.push(b']');

            let json_str = String::from_utf8(json_output).map_err(|e| e.to_string())?;

            Ok(json_str)
        })
        .await;

        info!(elapsed = ?_t0.elapsed(), "get_rows finished (Sparse Index)");
        return handle;
    }

    // Build filter index synchronously, then use fast path
    info!("No filter index available, building synchronously...");

    let index_result = {
        let active = get_active_data(state.inner())?;
        crate::filter::build_filter_index(active.lf, &filters, &active.schema, filter_key.clone())
    };

    match index_result {
        Ok(index) => {
            info!(
                "Filter index built with {} rows, storing and using fast path",
                index.count
            );

            // Get the row IDs for this page BEFORE storing (to avoid lock contention)
            let row_ids = index
                .get_page_row_ids(start as usize, limit as usize)
                .map(|ids| ids.to_vec());

            // Store index for future requests
            {
                let _ = crate::service::DataService::with_session_write(state.inner(), |session| {
                    session.filter_index = Some(index);
                    Ok(())
                });
            }

            // Now use the sparse index path if we have row IDs
            if let Some(row_ids) = row_ids {
                info!(
                    start,
                    limit,
                    num_ids = row_ids.len(),
                    "Using freshly built Filter Index + Sparse Index!"
                );

                // Get session data needed for sparse index access
                let (mmap, sparse_index, delimiter, header_byte_width, num_columns, headers) = {
                    let guard = state.session.read();
                    let session = guard.as_ref().ok_or("No file loaded")?;
                    let mmap = session.mmap.clone().ok_or("No mmap available")?;
                    let sparse_index = session.row_index.clone();
                    let delimiter = session.delimiter;
                    let header_byte_width = session.header_byte_width;
                    let num_columns = session.num_columns;

                    let ad = session.active_data()?;
                    let headers: Vec<String> = ad
                        .schema
                        .iter_names()
                        .map(|s| s.to_string())
                        .filter(|s| s != ROW_ID_COLUMN)
                        .collect();

                    (
                        mmap,
                        sparse_index,
                        delimiter,
                        header_byte_width,
                        num_columns,
                        headers,
                    )
                };

                let columns_clone = columns.clone();

                let handle = DataService::run_blocking("get_rows_sparse_fresh", move || {
                    let rows = crate::indexing::random_access::fetch_rows_by_ids(
                        &mmap,
                        &sparse_index,
                        &row_ids,
                        delimiter,
                        header_byte_width,
                        num_columns,
                    );

                    // Convert to JSON (same as before)
                    let mut json_output = Vec::with_capacity(4096);
                    json_output.push(b'[');

                    for (row_idx, row) in rows.iter().enumerate() {
                        if row_idx > 0 {
                            json_output.push(b',');
                        }
                        json_output.push(b'{');

                        let mut first_col = true;
                        for (col_idx, value) in row.iter().enumerate() {
                            let header = headers.get(col_idx);
                            let should_include = if let Some(cols) = &columns_clone {
                                header.map(|h| cols.contains(h)).unwrap_or(false)
                            } else {
                                true
                            };

                            if should_include {
                                if !first_col {
                                    json_output.push(b',');
                                }
                                first_col = false;

                                if let Some(h) = header {
                                    let key_json = serde_json::to_string(h)
                                        .unwrap_or_else(|_| format!("\"{}\"", h));
                                    json_output.extend_from_slice(key_json.as_bytes());
                                    json_output.push(b':');
                                    let val_json = serde_json::to_string(value)
                                        .unwrap_or_else(|_| format!("\"{}\"", value));
                                    json_output.extend_from_slice(val_json.as_bytes());
                                }
                            }
                        }

                        json_output.push(b'}');
                    }

                    json_output.push(b']');
                    String::from_utf8(json_output).map_err(|e| e.to_string())
                })
                .await;

                info!(elapsed = ?_t0.elapsed(), "get_rows finished (Sparse Index Fresh)");
                return handle;
            }
        }
        Err(e) => {
            info!("Filter index build failed: {}, falling back to disk", e);
        }
    }

    // Disk fallback (slow path - only before index is ready)
    let active = get_active_data(state.inner())?;
    let lf = active.lf;
    let schema = active.schema;
    let source = match active.engine {
        crate::state::Engine::Parquet => "parquet",
        crate::state::Engine::Csv => "csv",
    };

    let handle = DataService::run_blocking("get_rows_disk", move || {
        let active_lf = {
            let lf = apply_filters(lf, &filters, &schema);
            project_columns(lf, &columns)
        };

        log_disk_scan(source, start, limit);

        let mut df = paginate(active_lf, start, limit)
            .collect()
            .map_err(|e: polars::error::PolarsError| e.to_string())?;

        if df.height() == 0 {
            log_end_of_data(source, start, limit);
        }

        let _ = df.drop_in_place(ROW_ID_COLUMN);
        df_page_to_json(&mut df)
    })
    .await;

    info!(elapsed = ?_t0.elapsed(), "get_rows finished (Disk)");

    handle
}

pub async fn get_filtered_row_count(
    filters: Vec<Filter>,
    state: State<'_, AppState>,
) -> Result<usize, String> {
    // Handle empty filters (reset)
    if filters.is_empty() {
        return DataService::with_session_write(state.inner(), |session| {
            session.filter_cache.clear_all();
            Ok(session.total_rows)
        });
    }

    // Ensure filter job is running
    let mut rx = ensure_filter_job(&state, filters.clone())?;

    // Wait for result
    if rx.borrow().is_none() {
        let _ = rx.changed().await.map_err(|_| "Filter job cancelled")?;
    }

    let (count, preview_opt, filter_index_opt) =
        rx.borrow().clone().ok_or("Filter job returned None")?;

    // Store filter index if available
    if let Some(fi) = filter_index_opt {
        let _ = DataService::with_session_write(state.inner(), move |session| {
            session.filter_index = Some(fi);
            Ok(())
        });
    }

    // Update state with preview
    let preview_opt_clone = preview_opt.clone(); // Clone for closure
    let filters_clone_1 = filters.clone();
    let _ = DataService::with_session_write(state.inner(), move |session| {
        let key = crate::state::FilterCache::make_key(&filters_clone_1);

        // Build the new Active State
        let mut active_state = crate::state::ActiveFilterState {
            key: key.clone(),
            preview: preview_opt_clone.clone(),
            full: None,
        };

        // If we collected everything, we can also set the main cache!
        if let Some(df) = &preview_opt_clone {
            if df.height() == count {
                active_state.full = Some(df.clone());
                session.filter_cache.put_lru(key, df.clone());
                info!("Result small enough to fully cache synchronously.");
            }
        }

        session.filter_cache.active = Some(active_state);
        Ok(())
    });

    // Spawn background cache if needed
    let needs_background_cache =
        count > 0 && (preview_opt.is_none() || preview_opt.as_ref().unwrap().height() < count);

    if needs_background_cache && count <= CACHE_ROW_LIMIT {
        let state_clone = state.inner().clone();
        let filters_clone = filters.clone();

        // Use async runtime's blocking pool for consistency/logging
        let _ = tauri::async_runtime::spawn(async move {
            let _ =
                crate::service::DataService::run_blocking("background_cache_collect", move || {
                    // Build filtered LF via service for consistency
                    let (active_lf, _schema) = crate::service::DataService::active_filtered_lf(
                        &state_clone,
                        &filters_clone,
                    )?;
                    info!(count, "Result small. Caching in RAM (Background).");
                    let df = active_lf.collect().map_err(|e| e.to_string())?;

                    let _ = DataService::with_session_write(&state_clone, move |session| {
                        let key = crate::state::FilterCache::make_key(&filters_clone);

                        // Only update if the active state still matches (hasn't been replaced)
                        if let Some(active) = &mut session.filter_cache.active {
                            if active.key == key {
                                active.full = Some(df.clone());
                                // Also put in LRU
                                session.filter_cache.put_lru(key, df);
                            }
                        }
                        Ok(())
                    });
                    info!("Background cache update complete.");
                    Ok(())
                })
                .await;
        });
    } else if count > CACHE_ROW_LIMIT {
        info!(count, "Result huge. Skipping RAM cache.");
    }

    Ok(count)
}

pub async fn explain_filters(
    filters: Vec<Filter>,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let (lf, schema, source) = {
        let guard = state.session.read();
        let session = guard.as_ref().ok_or("No file loaded")?;
        let active = session.active_data()?;
        let src = match active.engine {
            crate::state::Engine::Parquet => "parquet",
            crate::state::Engine::Csv => "csv",
        };
        (active.lf, active.schema, src)
    };

    let res = crate::service::DataService::run_blocking("explain_filters", move || {
        let active_lf = {
            let lf = apply_filters(lf, &filters, &schema);
            project_columns(lf, &None)
        };
        let plan = active_lf
            .explain(true)
            .map_err(|e: polars::error::PolarsError| e.to_string())?;
        Ok::<String, String>(plan)
    })
    .await;
    match &res {
        Ok(_) => info!(source, "using frame"),
        Err(e) => error!(error = %e, "ERR"),
    }
    res
}
