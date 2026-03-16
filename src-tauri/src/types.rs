use polars::prelude::Null;
use polars::prelude::*;

#[derive(Clone, Debug)]
pub struct DetectOpts {
    pub enable_bool: bool,
    pub enable_int: bool,
    pub enable_float: bool,
    pub enable_date: bool,
    pub sample_rows: Option<usize>,
}

// Selective type detection: cast a Utf8 column only if casting introduces no new nulls.\n// Preference order: Bool -> Int64 -> Float64 -> Date (if enabled). Mixed columns stay Utf8.
use tracing::info;

pub fn detect_types_selective(
    target_lf: LazyFrame,
    sample_lf: LazyFrame, // specific LF for sampling (already limited or optimized)
    schema: &Schema,
    opts: &DetectOpts,
) -> Result<(LazyFrame, Schema, usize), String> {
    let start_total = std::time::Instant::now();
    info!("Detecting types selectively.");
    // -------------------------------------------------------------------------
    // PHASE 1: Eager Sampling
    // -------------------------------------------------------------------------
    let start_sampling = std::time::Instant::now();
    let sample_size = opts.sample_rows.unwrap_or(2000);

    // Use the provided sample_lf directly
    // Caller is responsible for limits/optimizations on sample_lf
    let sample_df = sample_lf.collect().map_err(|e| e.to_string())?;
    let actual_sample_rows = sample_df.height();

    let sampling_duration = start_sampling.elapsed();
    info!(
        "[TRACE] Phase 1 - Sampling ({} rows requested, {} actual): {:?}",
        sample_size, actual_sample_rows, sampling_duration
    );

    // Warn if sample is small - types detected on small samples may not apply to full data
    if actual_sample_rows < 10000 {
        info!(
            "[WARN] Type detection using only {} rows. Mixed-type columns may be misdetected.",
            actual_sample_rows
        );
    }

    let mut with_exprs: Vec<Expr> = Vec::new();
    let mut typed_count = 0usize;

    // -------------------------------------------------------------------------
    // PHASE 2: In-Memory Inspection (Eager)
    // -------------------------------------------------------------------------
    let start_inspection = std::time::Instant::now();
    let mut bool_time = std::time::Duration::ZERO;
    let mut int_time = std::time::Duration::ZERO;
    let mut float_time = std::time::Duration::ZERO;
    let mut date_time = std::time::Duration::ZERO;
    let mut column_count = 0;
    let mut string_column_count = 0;

    for field in schema.iter_fields() {
        let name = field.name();
        column_count += 1;

        // Retrieve the column from the sampled DataFrame
        let s = match sample_df.column(name.as_str()) {
            Ok(s) => s,
            Err(_) => {
                with_exprs.push(col(name.as_str()));
                continue;
            }
        };

        // Only attempt detection on String columns
        if !matches!(s.dtype(), DataType::String) {
            with_exprs.push(col(name.as_str()));
            continue;
        }

        string_column_count += 1;
        let ca = s.str().map_err(|e| e.to_string())?;
        let original_nulls = ca.null_count();
        let len = ca.len();

        // If column is empty or fully null, safe to keep as String
        if len == 0 || original_nulls == len {
            with_exprs.push(col(name.as_str()));
            continue;
        }

        // --- Type Detection Heuristics ---

        // A. Boolean Check
        // Intentionally exclude "1" and "0" - they're typically numeric flags, not booleans
        let start_bool = std::time::Instant::now();
        let mut is_bool_candidate = false;
        if opts.enable_bool {
            let first_val = ca.into_iter().flatten().next();
            if let Some(v) = first_val {
                let v_lower = v.to_lowercase();
                if matches!(
                    v_lower.as_str(),
                    "true" | "false" | "t" | "f" | "yes" | "no" | "y" | "n"
                ) {
                    is_bool_candidate = true;
                }
            }
        }

        if is_bool_candidate {
            let true_vals = ["true", "t", "yes", "y"];
            let false_vals = ["false", "f", "no", "n"];

            let mut valid_count = 0;
            for opt_v in ca.into_iter() {
                if let Some(v) = opt_v {
                    let vl = v.to_lowercase();
                    if true_vals.contains(&vl.as_str()) || false_vals.contains(&vl.as_str()) {
                        valid_count += 1;
                    }
                }
            }

            // If all non-null values are valid booleans
            if valid_count + original_nulls == len {
                typed_count += 1;

                // Build the Lazy Plan
                // Optimization: Avoid .str().to_lowercase() on the full column (expensive alloc).
                // Match against explicit case variations directly.
                let true_variants = [
                    "true", "True", "TRUE", "t", "T", "yes", "Yes", "YES", "y", "Y",
                ];
                let false_variants = [
                    "false", "False", "FALSE", "f", "F", "no", "No", "NO", "n", "N",
                ];

                let e = col(name.as_str());
                let is_true = e.clone().is_in(lit(Series::new("".into(), true_variants)));
                let is_false = e.clone().is_in(lit(Series::new("".into(), false_variants)));

                with_exprs.push(
                    when(is_true)
                        .then(lit(true))
                        .when(is_false)
                        .then(lit(false))
                        .otherwise(lit(Null {}))
                        .alias(name.as_str()),
                );
                bool_time += start_bool.elapsed();
                continue;
            }
        }
        bool_time += start_bool.elapsed();

        // B. Integer Check
        let start_int = std::time::Instant::now();
        if opts.enable_int {
            if let Ok(casted) = s.cast(&DataType::Int64) {
                if casted.null_count() == original_nulls {
                    typed_count += 1;
                    with_exprs.push(col(name.as_str()).cast(DataType::Int64));
                    int_time += start_int.elapsed();
                    continue;
                }
            }
        }
        int_time += start_int.elapsed();

        // C. Float Check
        let start_float = std::time::Instant::now();
        if opts.enable_float {
            if let Ok(casted) = s.cast(&DataType::Float64) {
                if casted.null_count() == original_nulls {
                    typed_count += 1;
                    with_exprs.push(col(name.as_str()).cast(DataType::Float64));
                    float_time += start_float.elapsed();
                    continue;
                }
            }
        }
        float_time += start_float.elapsed();

        // D. Date Check
        let start_date = std::time::Instant::now();
        if opts.enable_date {
            let first_val = ca.into_iter().flatten().next();
            let looks_like_date = first_val
                .map(|v| v.contains('-') || v.contains('/'))
                .unwrap_or(false);

            if looks_like_date {
                let date_opts = StrptimeOptions {
                    format: None,
                    strict: false,
                    exact: false,
                    cache: true,
                    ..Default::default()
                };

                // Use the same parsing method for validation and execution
                let date_series = s.str().map_err(|e| e.to_string())?.as_date(None, false);
                if let Ok(casted_series) = date_series {
                    if casted_series.null_count() == original_nulls {
                        typed_count += 1;
                        with_exprs.push(
                            col(name.as_str())
                                .str()
                                .to_date(date_opts)
                                .alias(name.as_str()),
                        );
                        date_time += start_date.elapsed();
                        continue;
                    }
                }
            }
        }
        date_time += start_date.elapsed();

        // Fallback: Keep as String if no type matches
        with_exprs.push(col(name.as_str()));
    }

    let inspection_duration = start_inspection.elapsed();
    info!(
        "[TRACE] Phase 2 - In-Memory Inspection: {:?}",
        inspection_duration
    );
    info!("[TRACE]   - Total columns: {}", column_count);
    info!("[TRACE]   - String columns: {}", string_column_count);
    info!("[TRACE]   - Types detected: {}", typed_count);
    info!("[TRACE]   - Bool detection: {:?}", bool_time);
    info!("[TRACE]   - Int detection: {:?}", int_time);
    info!("[TRACE]   - Float detection: {:?}", float_time);
    info!("[TRACE]   - Date detection: {:?}", date_time);

    // -------------------------------------------------------------------------
    // PHASE 3: Build Final Lazy Plan
    // -------------------------------------------------------------------------
    let start_lazy = std::time::Instant::now();
    let new_lf = target_lf.with_columns(with_exprs);

    let new_schema = new_lf
        .clone()
        .collect_schema()
        .map_err(|e| e.to_string())?
        .as_ref()
        .clone();

    let lazy_duration = start_lazy.elapsed();
    info!("[TRACE] Phase 3 - Build Lazy Plan: {:?}", lazy_duration);

    let total_duration = start_total.elapsed();
    info!("[TRACE] TOTAL detect_types_selective: {:?}", total_duration);

    Ok((new_lf, new_schema, typed_count))
}
