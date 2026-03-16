use thiserror::Error;

pub type AppResult<T> = Result<T, AppError>;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("I/O error {path:?}: {source}")]
    Io {
        #[source]
        source: std::io::Error,
        path: Option<String>,
    },

    #[error("Polars error: {0}")]
    Polars(#[from] polars::error::PolarsError),

    #[error("Serde JSON error: {0}")]
    SerdeJson(#[from] serde_json::Error),

    #[error("Encoding error: {0}")]
    Encoding(String),

    #[error("{0}")]
    Msg(String),
}

impl AppError {
    pub fn io_with_path(err: std::io::Error, path: impl Into<String>) -> Self {
        AppError::Io {
            source: err,
            path: Some(path.into()),
        }
    }

    pub fn io(err: std::io::Error) -> Self {
        AppError::Io {
            source: err,
            path: None,
        }
    }
}

impl From<&str> for AppError {
    fn from(s: &str) -> Self { AppError::Msg(s.to_string()) }
}

impl From<String> for AppError {
    fn from(s: String) -> Self { AppError::Msg(s) }
}

impl From<std::io::Error> for AppError {
    fn from(err: std::io::Error) -> Self {
        AppError::io(err)
    }
}

// Small helper trait to reduce repeated `map_err(|e| e.to_string())` boilerplate
pub trait ResultExt<T> {
    fn string_err(self) -> Result<T, String>;
}

impl<T, E> ResultExt<T> for Result<T, E>
where
    E: std::fmt::Display,
{
    #[inline]
    fn string_err(self) -> Result<T, String> {
        self.map_err(|e| e.to_string())
    }
}
