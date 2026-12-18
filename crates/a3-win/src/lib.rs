pub mod dpapi;
pub mod job;
pub mod layout;
pub mod lease;
pub mod memory;
pub mod sqlite;

#[derive(Debug, thiserror::Error)]
pub enum WinError {
    #[error("DPAPI error: {0}")]
    Dpapi(String),
    #[error("Base64 decode error: {0}")]
    Base64(#[from] base64::DecodeError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("SQLite error ({code}): {message}")]
    Sqlite { code: i32, message: String },
    #[error("Writer lease held or invalid: {0}")]
    Lease(String),
    #[error("Windows OS error ({code}): {message}")]
    Os { code: u32, message: String },
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, WinError>;
