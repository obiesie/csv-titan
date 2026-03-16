use lru::LruCache;
use parking_lot::RwLock;
use polars::prelude::*;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

pub const FILTER_LRU_CAPACITY: usize = 15;

#[derive(Clone, Default)]
pub struct ActiveFilterState {
    pub key: String,
    pub full: Option<DataFrame>,
    pub preview: Option<DataFrame>,
}

#[derive(Clone)]
pub struct FilterCache {
    pub active: Option<ActiveFilterState>,
    pub lru: LruCache<String, DataFrame>,
}

impl FilterCache {
    pub fn new() -> Self {
        let cap = NonZeroUsize::new(FILTER_LRU_CAPACITY).unwrap_or(NonZeroUsize::new(1).unwrap());
        Self {
            active: None,
            lru: LruCache::new(cap),
        }
    }

    // Build a stable key representing a set of enabled filters
    pub fn make_key(filters: &[crate::filter::Filter]) -> String {
        let mut items: Vec<(String, String, String)> = filters
            .iter()
            .filter(|f| f.enabled)
            .map(|f| (f.column.clone(), f.operator.to_string(), f.value.clone()))
            .collect();
        items.sort_unstable();
        serde_json::to_string(&items).unwrap_or_default()
    }

    pub fn clear_all(&mut self) {
        self.active = None;
        self.lru.clear();
    }

    /// Clear only the active filter state, preserving the LRU cache for historical filter results
    pub fn clear_active(&mut self) {
        self.active = None;
    }

    pub fn get_lru(&self, key: &str) -> Option<&DataFrame> {
        self.lru.peek(key)
    }

    pub fn put_lru(&mut self, key: String, df: DataFrame) {
        self.lru.put(key, df);
    }

    /// Try to get a JSON page from ANY cache (Active Full, Active Preview, or LRU)
    pub fn get_cached_json(
        &self,
        current_key: &str,
        start: u32,
        limit: u32,
        columns: Option<&[String]>,
    ) -> Result<Option<String>, String> {
        // 1. Check LRU (Exact Match)
        if let Some(df) = self.get_lru(current_key) {
            return Ok(Some(self.slice_to_json(df, start, limit, columns)?));
        }

        // 2. Check Active State
        if let Some(active) = &self.active {
            // Only use active state if keys MATCH
            if active.key == current_key {
                // A) Full Result
                if let Some(df) = &active.full {
                    return Ok(Some(self.slice_to_json(df, start, limit, columns)?));
                }
                // B) Preview (Only for start of file)
                if let Some(df) = &active.preview {
                    if start == 0 && (limit as usize) <= df.height() {
                        return Ok(Some(self.slice_to_json(df, start, limit, columns)?));
                    }
                }
            }
        }

        Ok(None)
    }

    fn slice_to_json(
        &self,
        df: &DataFrame,
        start: u32,
        limit: u32,
        columns: Option<&[String]>,
    ) -> Result<String, String> {
        let mut sliced = df.slice(start as i64, limit as usize);
        // Apply projection if requested
        if let Some(cols) = columns {
            if !cols.is_empty() {
                let col_refs: Vec<&str> = cols.iter().map(|s| s.as_str()).collect();
                if let Ok(projected) = sliced.select(col_refs) {
                    sliced = projected;
                }
            }
        }
        crate::commands::df_page_to_json(&mut sliced)
    }
}

impl Default for FilterCache {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;


    #[test]
    fn test_filter_cache_clear_all() {
        let mut cache = FilterCache::new();
        let key = "test_key".to_string();
        let df = DataFrame::default();

        // Populate cache
        cache.active = Some(ActiveFilterState {
            key: key.clone(),
            full: Some(df.clone()),
            preview: None,
        });
        cache.put_lru(key.clone(), df);

        // Verify population
        assert!(cache.active.is_some());
        assert!(cache.get_lru(&key).is_some());

        // ACTION: Clear all
        cache.clear_all();

        // Verify cleared
        assert!(cache.active.is_none(), "Active state should be cleared");
        assert!(cache.get_lru(&key).is_none(), "LRU should be cleared");
    }
}

/// A row that failed to parse during CSV processing
#[derive(Clone, Debug, serde::Serialize)]
pub struct QuarantinedRow {
    pub line_number: usize,
    pub raw_content: String,
    pub error_msg: String,
}

pub struct SessionState {
    pub active_frame: Option<LazyFrame>,
    pub active_schema: Option<Schema>,
    pub parquet_frame: Option<LazyFrame>,
    pub parquet_schema: Option<Schema>,
    pub total_rows: usize,
    pub row_index: Vec<(usize, u64)>,
    pub file_path: String,
    pub file_size: u64,
    pub parquet_path: Option<String>,
    pub using_parquet: bool,
    pub is_indexing: bool,
    pub is_converting: bool,
    pub safe_mode: bool,
    pub detected_encoding: String,
    pub header_byte_width: usize,
    pub num_columns: usize,
    pub filter_cache: FilterCache,
    pub mmap: Option<Arc<memmap2::Mmap>>,
    pub id: String,
    pub active_filter_job: Option<ActiveFilterJob>,
    pub filter_index: Option<crate::filter::FilterIndex>,

    // Caches
    pub parquet_column_stats: HashMap<String, crate::parquet_stats::ColumnStats>,
    pub csv_column_stats: HashMap<String, crate::parquet_stats::ColumnStats>,
    pub delimiter: u8,        // Detected delimiter (comma, pipe, tab, semicolon)
    pub bad_row_count: usize, // Rows that failed to parse (malformed CSV)
    pub bad_rows: Vec<QuarantinedRow>, // Captured malformed row content
    pub has_header: bool,     // Current user setting for header mode
    pub enable_quoting: bool,

    // Background Tasks (Isolated Task Pattern)
    pub indexing_task:
        Option<crate::task::TaskHandle<Result<crate::indexing::IndexResult, String>>>,
    pub conversion_task:
        Option<crate::task::TaskHandle<Result<crate::conversion::ParquetResult, String>>>,
}

pub struct ActiveFilterJob {
    pub id: String,
    pub filters: Vec<crate::filter::Filter>,
    pub handle: crate::task::TaskHandle<crate::filter::job::FilterJobResult>,
}

#[derive(Clone)]
pub struct AppState {
    pub session: Arc<RwLock<Option<SessionState>>>,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            session: Arc::new(RwLock::new(None)),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Engine {
    Csv,
    Parquet,
}

#[derive(Clone)]
pub struct ActiveData {
    pub engine: Engine,
    pub lf: LazyFrame,
    pub schema: Schema,
    pub path: Option<String>,
}

impl SessionState {
    pub fn active_data(&self) -> Result<ActiveData, String> {
        if let (Some(pf), Some(ps)) = (&self.parquet_frame, &self.parquet_schema) {
            // Parquet active - return directly (no transformation needed since header is set at file open)
            Ok(ActiveData {
                engine: Engine::Parquet,
                lf: pf.clone(),
                schema: ps.clone(),
                path: self.parquet_path.clone(),
            })
        } else {
            Ok(ActiveData {
                engine: Engine::Csv,
                lf: self.active_frame.as_ref().ok_or("No file loaded")?.clone(),
                schema: self
                    .active_schema
                    .as_ref()
                    .ok_or("No schema loaded")?
                    .clone(),
                path: Some(self.file_path.clone()),
            })
        }
    }

    pub fn stats_cache_mut(
        &mut self,
        engine: Engine,
    ) -> &mut HashMap<String, crate::parquet_stats::ColumnStats> {
        match engine {
            Engine::Parquet => &mut self.parquet_column_stats,
            Engine::Csv => &mut self.csv_column_stats,
        }
    }
}

pub fn get_active_data(state: &AppState) -> Result<ActiveData, String> {
    let guard = state.session.read();
    let session = guard.as_ref().ok_or("No file loaded")?;
    session.active_data()
}
