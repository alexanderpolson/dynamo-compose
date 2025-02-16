use crate::client::parser::error::prelude::*;
use aws_sdk_dynamodb::operation::get_item::GetItemError;
use aws_sdk_dynamodb::operation::query::QueryError;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use thiserror::Error;

pub mod prelude {
    pub use super::CreateEntityError;
    pub use super::DeleteEntityError;
    pub use super::GetEntityError;
    pub use super::ListEntitiesError;
    pub use super::ListEntityHistoryError;
    pub use super::UpdateEntityError;
}

#[derive(Error, Debug)]
pub enum CreateEntityError {
    #[error(transparent)]
    CreationFailure(#[from] TransactWriteItemsError),
    #[error("A sub-entity necessary to create this entity is missing.")]
    SubEntityMissing { entity_type: &'static str },
    #[error("Getting a sub-entity failed.")]
    GetSubEntityFailure(GetEntityError),
    #[error("The entity trying to be created, already exists.")]
    EntityAlreadyExists,
    #[error(transparent)]
    DeserializationFailure(#[from] DynamoDbQueryResultParserError),
    #[error("Creation succeeded but entity cannot be retrieved.")]
    EntityMissingAfterCreate,
    #[error(transparent)]
    GetFailedAfterCreate(GetEntityError),
    #[error("")]
    Unknown,
}

#[derive(Error, Debug)]
pub enum GetEntityError {
    #[error(transparent)]
    GetItemFailure(#[from] GetItemError),
    #[error(transparent)]
    DeserializationFailure(#[from] DynamoDbQueryResultParserError),
    #[error(transparent)]
    ListSubItemsFailures(#[from] ListEntitiesError),
}

#[derive(Error, Debug)]
pub enum ListEntitiesError {
    #[error(transparent)]
    ListError(#[from] QueryError),
    #[error(transparent)]
    DeserializationError(#[from] DynamoDbQueryResultParserError),
    #[error("An unknown error occurred")]
    UnknownError,
}

#[derive(Error, Debug)]
pub enum UpdateEntityError {
    #[error("An entity doesn't exist for the provided key.")]
    NoSuchEntity,
    #[error("Either the entity doesn't exist or there's a version mismatch")]
    ConditionalCheckFailed,

    // Updates can involve creates, deletes and gets.
    #[error(transparent)]
    CreateError(#[from] CreateEntityError),
    #[error(transparent)]
    GetError(#[from] GetEntityError),
    #[error(transparent)]
    DeleteError(#[from] DeleteEntityError),
    #[error(transparent)]
    ListError(#[from] ListEntitiesError),
    #[error("A required sub entity is missing")]
    MissingSubEntity,
    #[error("An error occurred trying to get a sub entity.")]
    GetSubEntityFailure(GetEntityError),
    #[error(transparent)]
    UpdateFailure(#[from] TransactWriteItemsError),
}

#[derive(Debug, Error)]
pub enum ListEntityHistoryError {
    #[error(transparent)]
    QueryError(#[from] QueryError),
}

#[derive(Error, Debug)]
pub enum DeleteEntityError {
    #[error(transparent)]
    DeleteFailure(#[from] TransactWriteItemsError),
    #[error("The entity that was requested to be deleted doesn't exist.")]
    NoSuchEntity,
    #[error("Unable to get entities to delete.")]
    // TODO: Not sure why this is showing up as dead since it's being used.
    #[allow(dead_code)]
    GetForDeleteError,
}
