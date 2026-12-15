use std::{error::Error, fmt};

#[derive(Debug)]
pub enum ContractError {
    Validation {
        field: &'static str,
        message: &'static str,
    },
    Json(serde_json::Error),
}

impl ContractError {
    pub(crate) fn invalid(field: &'static str, message: &'static str) -> Self {
        Self::Validation { field, message }
    }
}

impl fmt::Display for ContractError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation { field, message } => write!(formatter, "{field}: {message}"),
            Self::Json(error) => write!(formatter, "JSON 契约错误: {error}"),
        }
    }
}

impl Error for ContractError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Json(error) => Some(error),
            Self::Validation { .. } => None,
        }
    }
}

impl From<serde_json::Error> for ContractError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

pub type Result<T> = std::result::Result<T, ContractError>;
