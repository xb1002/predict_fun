use std::{error::Error, fmt, io};

#[derive(Debug)]
pub enum ModelError {
    Invalid(String),
    Native(String),
    Io(io::Error),
    External {
        operation: &'static str,
        source: Box<dyn Error + Send + Sync>,
    },
}

impl ModelError {
    pub(crate) fn external(
        operation: &'static str,
        source: impl Error + Send + Sync + 'static,
    ) -> Self {
        Self::External {
            operation,
            source: Box::new(source),
        }
    }
}

impl fmt::Display for ModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => f.write_str(message),
            Self::Native(message) => write!(f, "LightGBM: {message}"),
            Self::Io(error) => error.fmt(f),
            Self::External { operation, source } => write!(f, "{operation}: {source}"),
        }
    }
}

impl Error for ModelError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::External { source, .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

impl From<io::Error> for ModelError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
impl From<serde_json::Error> for ModelError {
    fn from(error: serde_json::Error) -> Self {
        Self::external("JSON", error)
    }
}
impl From<csv::Error> for ModelError {
    fn from(error: csv::Error) -> Self {
        Self::external("CSV", error)
    }
}

pub type Result<T> = std::result::Result<T, ModelError>;

pub(crate) fn ensure(condition: bool, message: impl Into<String>) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(ModelError::Invalid(message.into()))
    }
}
