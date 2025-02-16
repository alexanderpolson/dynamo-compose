use thiserror::Error;

pub mod prelude {
    pub use super::DynamoDbQueryResultParserError;
}

#[derive(Error, Debug)]
pub enum DynamoDbQueryResultParserError {
    #[error("A value is missing for the provided key")]
    NoValueForKey { key: &'static str },
    #[error("The type requested for the given key is incorrect.")]
    IncorrectTypeForKey { key: &'static str },
    #[error("The value being parsed was in an unexpected format.")]
    IncorrectFormat,
    #[error(transparent)]
    UnexpectedValue(#[from] serde_json::Error),
}
