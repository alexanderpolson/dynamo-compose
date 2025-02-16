pub mod error;

use aws_config::SdkConfig;
use aws_sdk_dynamodb::operation::get_item::GetItemError;
use aws_sdk_dynamodb::operation::query::QueryError;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::types::{AttributeValue, Delete, Put, TransactWriteItem, Update};
use aws_sdk_dynamodb::Client;
use futures::future::try_join_all;
use itertools::Itertools;
use regex::Regex;
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use thiserror::Error;
use time::OffsetDateTime;
use serde::Serialize;
use crate::DynamoDbQueryResultParserError::{IncorrectTypeForKey, NoValueForKey};

pub mod prelude {
    pub use super::PRIMARY_KEY;
    pub use super::SEARCH_KEY;
    pub use super::ENTITY_INITIAL_VERSION;
    pub use super::ENTITY_VERSION_KEY;
    pub use super::EntityAttributeValues;
    pub use super::DynamoDbQueryResultParser;
    pub use super::Entity;
    pub use super::EntityKey;
    pub use super::EntityId;
    pub use super::EntityAndId;
    pub use super::EntityVersion;
    pub use super::QueryFilter;
    pub use super::EntityQuery;
    pub use super::DynamoDbModelClient;

    pub use super::error::prelude::*;
    pub use super::EntityParseError;
    pub use super::DynamoDbQueryResultParserError;

    pub use super::CreateEntityError;
    pub use super::GetEntityError;
    pub use super::DeleteEntityError;
    pub use super::ListEntitiesError;
    pub use super::ListEntityHistoryError;
    pub use super::UpdateEntityError;
}

pub const PRIMARY_KEY: &str = "pk";
pub const SEARCH_KEY: &str = "sk";

const ENTITY_CHANGE_LOG: &str = "change_log";
pub const ENTITY_VERSION_KEY: &str = "entity_version";
const ENTITY_UPDATED_AT: &str = "entity_updated_at";
const ENTITY_KEY_PATTERN: &str = "^([a-z_]+)\\|(.+)";
const EXPECTED_ENTITY_KEY_PATTERN_CAPTURE_COUNT: usize = 3;
pub type EntityAttributeValues = HashMap<String, AttributeValue>;

#[derive(Error, Debug)]
pub enum EntityParseError {
    #[error("The provided String didn't match the entity id pattern.")]
    PatternMismatch,
    #[error("No matches found for entity id.")]
    MatchingError,
    #[error("Unexpected entity type captured.")]
    EntityTypeMismatch {
        expected: &'static str,
        actual: String,
    },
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

#[derive(Debug)]
pub struct DynamoDbQueryResultParser {
    item: EntityAttributeValues,
}

impl DynamoDbQueryResultParser {

    pub fn new(item: EntityAttributeValues) -> Self {
        Self { item }
    }

    pub fn as_entity_key(
        &self,
        key: &'static str,
        expected_entity_type: &'static str,
    ) -> Result<EntityKey, DynamoDbQueryResultParserError> {
        let value = self.as_s(key)?;
        log::debug!(
            "DynamoDbQueryResultParser::as_entity_key value: {:?}",
            value
        );
        match EntityKey::from_string(expected_entity_type, &value) {
            Ok(id) => Ok(EntityKey::new(expected_entity_type, id, key)),
            Err(_) => Err(IncorrectTypeForKey { key }),
        }
    }

    pub fn as_s(&self, key: &'static str) -> Result<String, DynamoDbQueryResultParserError> {
        match self.as_option_s(key) {
            Ok(Some(value)) => Ok(value.clone()),
            Ok(None) => Err(IncorrectTypeForKey { key }),
            Err(err) => Err(err),
        }
    }

    pub fn as_option_s(
        &self,
        key: &'static str,
    ) -> Result<Option<String>, DynamoDbQueryResultParserError> {
        match self.item.get(key) {
            Some(av) => match av.as_s() {
                Ok(value) => Ok(Some(value.clone())),
                Err(err) => {
                    log::error!("Error occurred when trying to get an option_s: {:?}", err);
                    Err(NoValueForKey { key })
                }
            },
            None => Ok(None),
        }
    }

    pub fn as_bool(&self, key: &'static str) -> Result<bool, DynamoDbQueryResultParserError> {
        match self.item.get(key) {
            Some(av) => match av.as_bool() {
                Ok(value) => Ok(value.clone()),
                Err(err) => {
                    log::error!("Error occurred when trying to get a bool: {:?}", err);
                    Err(IncorrectTypeForKey { key })
                }
            },
            None => Err(NoValueForKey { key }),
        }
    }

    pub fn entity_version(&self) -> Result<EntityVersion, DynamoDbQueryResultParserError> {
        Ok(self
            .as_option_n(ENTITY_VERSION_KEY)?
            .unwrap_or(ENTITY_INITIAL_VERSION))
    }

    pub fn as_option_n<T>(
        &self,
        key: &'static str,
    ) -> Result<Option<T>, DynamoDbQueryResultParserError>
    where
        T: FromStr,
    {
        match self.item.get(key) {
            Some(av) => match av.as_n() {
                Ok(value) => {
                    if let Ok(parsed_val) = value.parse::<T>() {
                        Ok(Some(parsed_val))
                    } else {
                        Err(IncorrectTypeForKey { key })
                    }
                }
                Err(err) => {
                    log::error!("Error occurred when trying to get an option_s: {:?}", err);
                    Err(NoValueForKey { key })
                }
            },
            None => Ok(None),
        }
    }

    pub fn as_n<T>(&self, key: &'static str) -> Result<T, DynamoDbQueryResultParserError>
    where
        T: FromStr,
    {
        match self.as_option_n::<T>(key) {
            Ok(Some(value)) => Ok(value),
            Ok(None) => Err(IncorrectTypeForKey { key }),
            Err(err) => Err(err),
        }
    }

    pub fn as_option_date_time(
        &self,
        key: &'static str,
    ) -> Result<Option<OffsetDateTime>, DynamoDbQueryResultParserError> {
        match self.as_n(key) {
            Ok(create_date_num) => match OffsetDateTime::from_unix_timestamp(create_date_num) {
                Ok(create_date) => Ok(Some(create_date)),
                Err(_) => Err(IncorrectTypeForKey { key }),
            },
            Err(_) => Err(IncorrectTypeForKey { key }),
        }
    }

    pub fn as_date_time(
        &self,
        key: &'static str,
    ) -> Result<OffsetDateTime, DynamoDbQueryResultParserError> {
        if let Some(date_time) = self.as_option_date_time(key)? {
            Ok(date_time)
        } else {
            Err(NoValueForKey { key })
        }
    }
}

#[derive(Clone, Debug)]
pub struct EntityKey {
    id: Option<String>,
    entity_type: &'static str,
    column_name: &'static str,
}

impl EntityKey {
    pub fn fq_key_for(entity_type: &'static str, id: &String) -> String {
        format!("{}|{}", entity_type, id)
    }

    pub fn new(entity_type: &'static str, id: String, column_name: &'static str) -> Self {
        Self {
            id: Some(id),
            entity_type,
            column_name,
        }
    }
    pub fn new_listable(entity_type: &'static str, column_name: &'static str) -> Self {
        Self {
            id: None,
            entity_type,
            column_name,
        }
    }

    pub fn id(&self) -> &Option<String> {
        &self.id
    }

    pub fn column_name(&self) -> &'static str {
        self.column_name
    }

    pub fn fq_key(&self) -> String {
        Self::fq_key_for(
            self.entity_type,
            self.id.as_ref().unwrap_or(&String::default()),
        )
    }

    fn entity_key_pattern() -> &'static Regex {
        static INSTANCE: OnceLock<Regex> = OnceLock::new();
        INSTANCE.get_or_init(|| Regex::new(ENTITY_KEY_PATTERN).unwrap())
    }

    pub fn from_string<'a>(
        expected_entity_type: &'static str,
        entity_key_str: &String,
    ) -> Result<String, EntityParseError> {
        match Self::entity_key_pattern().captures(entity_key_str) {
            Some(captures) => {
                if captures.len() != EXPECTED_ENTITY_KEY_PATTERN_CAPTURE_COUNT {
                    return Err(EntityParseError::MatchingError);
                }

                let captured_entity_type = captures.get(1).unwrap().as_str().to_owned();
                let captured_entity_id = captures.get(2).unwrap().as_str().to_string().clone();
                log::debug!(
                    "EntityKey::from_string expected type: {:?}",
                    expected_entity_type
                );
                log::debug!(
                    "EntityKey::from_string captured type: {:?}",
                    captured_entity_type
                );
                log::debug!("EntityKey::from_string id: {:?}", captured_entity_id);
                if expected_entity_type != captured_entity_type {
                    return Err(EntityParseError::EntityTypeMismatch {
                        expected: expected_entity_type,
                        actual: captured_entity_type,
                    });
                }
                Ok(captured_entity_id)
            }
            None => Err(EntityParseError::PatternMismatch),
        }
    }
}

impl Into<(String, AttributeValue)> for EntityKey {
    fn into(self) -> (String, AttributeValue) {
        (self.column_name.into(), AttributeValue::S(self.fq_key()))
    }
}

// This can't be used for both single gets and multiple queries because gets don't take an index.
pub trait EntityId<E>: Clone {
    fn primary_key(&self) -> EntityKey;
    fn search_key(&self) -> EntityKey;
}

pub struct QueryFilter {
    expression: String,
    attribute_values: EntityAttributeValues,
}

impl QueryFilter {
    pub fn new(expression: impl Into<String> + Sized) -> Self {
        Self {
            expression: expression.into(),
            attribute_values: HashMap::new(),
        }
    }

    pub fn add_attribute_value(&mut self, key: impl Into<String> + Sized, value: AttributeValue) {
        self.attribute_values.insert(key.into(), value);
    }
}

pub trait EntityQuery<E> {
    fn primary_key(&self) -> EntityKey;
    // TODO: Make this optional so that multiple, related entity types can be queried at the same time.
    // For example, an ExpenseCategory and its approvers.
    fn search_key(&self) -> EntityKey;
    fn index_name(&self) -> Option<&'static str> {
        None
    }
    fn filter(&self) -> Option<QueryFilter> {
        None
    }
}

pub type EntityVersion = u16;
pub const ENTITY_INITIAL_VERSION: EntityVersion = 0;

pub trait Entity<I>
where
    I: EntityId<Self>,
    Self: Sized,
{
    /// When true, will capture a record of changes that are made over time.
    fn is_auditable() -> bool {
        false
    }

    /// Get this Entity's version. This is used to provide consistent writes. When making updates to
    /// an Entity, this version is compared with the version of the Entity in the database. If they
    /// are the same, the write operation can proceed, otherwise it's rejected to prevent unintended
    /// overwriting of previously made changes.
    ///
    /// Implementations of this trait are expected to store the version number in the struct and
    /// return it with this function. Additionally, it is expected that it be read when deserialze
    /// is called.
    fn version(&self) -> EntityVersion;

    /// Serialize this Entity into Dynamo DB AttributeValues for persistence into the database.
    // TODO: This can probably be eliminated with the use of macros.
    fn serialize(_: &Self) -> EntityAttributeValues {
        EntityAttributeValues::new()
    }

    /// Deserialize Dynamo DB AttributeValues into an instance of this Entity. All implementations
    /// need to read the Entity's version number using DynamoDbQueryResultParser::entity_version().
    fn deserialize(
        parser: DynamoDbQueryResultParser,
        // This returns the id and entity because it's used for both get and list operations.
    ) -> Result<EntityAndId<I, Self>, DynamoDbQueryResultParserError>;
}

#[derive(Debug, Serialize)]
pub struct EntityAndId<I, E>
where
    I: EntityId<E>,
{
    id: I,
    entity: E,
}

impl<I, E> EntityAndId<I, E>
where
    I: EntityId<E>,
    E: Entity<I>,
{
    pub fn new(id: I, entity: E) -> Self {
        Self { id, entity }
    }

    // TODO: This should return a reference so calling code can determine if cloning is necessary/desired.
    pub fn id(&self) -> I {
        self.id.clone()
    }

    pub fn entity(&self) -> &E {
        &self.entity
    }

    pub fn decompose(self) -> (I, E) {
        (self.id, self.entity)
    }
}

impl<E, I> From<(I, E)> for EntityAndId<I, E>
where
    I: EntityId<E> + Clone,
    E: Entity<I>,
{
    fn from(value: (I, E)) -> Self {
        EntityAndId::new(value.0, value.1)
    }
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

/// Helper library for dealing with creating and access of entities in DynamoDB
pub struct DynamoDbModelClient {
    ddb: Arc<Client>,
    table_name: String,
    change_log_table_name: String,
}

impl DynamoDbModelClient {
    pub fn new(
        ddb: &Arc<Client>,
        table_name: impl Into<String> + Sized,
        change_log_table_name: impl Into<String> + Sized,
    ) -> DynamoDbModelClient {
        Self {
            ddb: ddb.clone(),
            table_name: table_name.into(),
            change_log_table_name: change_log_table_name.into(),
        }
    }

    // TODO: Not sure why this is showing up as dead since it's being used.
    #[allow(dead_code)]
    pub fn table_name(&self) -> &str {
        self.table_name.as_str()
    }

    fn change_log_pk<I, E>(id: &I) -> String
    where
        I: EntityId<E> + Clone + Debug,
        E: Entity<I>,
    {
        format!(
            "{}:{}/{}",
            ENTITY_CHANGE_LOG,
            id.primary_key().fq_key(),
            id.search_key().fq_key()
        )
    }

    fn change_log_put_request<I, E>(&self, id: &I, entity: &E) -> TransactWriteItem
    where
        I: EntityId<E> + Clone + Debug,
        E: Entity<I>,
    {
        // TODO: The colon needs to be changed to a different character.
        // https://trello.com/c/R74yWMtg
        let change_log_pk = Self::change_log_pk(id);

        // Ideally, only the difference between the old and new version of the entity would be
        // stored. This would require an additional get of the entity before creating the
        // transaction.
        let mut serialized_change_log = E::serialize(&entity);
        serialized_change_log.insert(
            ENTITY_UPDATED_AT.into(),
            AttributeValue::N(OffsetDateTime::now_utc().unix_timestamp().to_string()),
        );
        // This is no longer needed.
        serialized_change_log.remove(SEARCH_KEY);
        let version_value = serialized_change_log.remove(ENTITY_VERSION_KEY).unwrap();

        let condition_expression = format!(
            "attribute_not_exists({}) AND attribute_not_exists({})",
            PRIMARY_KEY, ENTITY_VERSION_KEY
        );
        let put_item = Put::builder()
            .table_name(self.change_log_table_name.clone())
            .set_item(Some(serialized_change_log))
            .item(PRIMARY_KEY, AttributeValue::S(change_log_pk.to_string()))
            .item(ENTITY_VERSION_KEY, version_value)
            .condition_expression(condition_expression)
            .build()
            .unwrap();
        TransactWriteItem::builder().put(put_item).build()
    }

    // I don't like the new id having to be passed in like this, but id generation can get
    // pretty specific. Will work on generalizing this after the first iteration.
    pub async fn create<I, E>(
        &self,
        new_id: &I,
        entity: &E,
    ) -> Result<EntityAndId<I, E>, CreateEntityError>
    where
        I: EntityId<E> + Clone + Debug,
        E: Entity<I>,
    {
        log::debug!("Create id: {:?}", new_id);

        let serialized = E::serialize(&entity);
        log::debug!("Serialized entity: {:?}", serialized);
        let (pk_col, pk_val) = new_id.primary_key().into();
        let (sk_col, sk_val) = new_id.search_key().into();
        log::debug!("PK: col: {:?}, val: {:?}", pk_col, pk_val);
        log::debug!("SK: col: {:?}, val: {:?}", sk_col, sk_val);

        let mut transact_write_items = vec![];

        let primary_record_put = TransactWriteItem::builder()
            .put(
                Put::builder()
                    .table_name(self.table_name.clone())
                    .set_item(Some(serialized))
                    .item(pk_col.clone(), pk_val)
                    .item(sk_col.clone(), sk_val)
                    .condition_expression(format!(
                        "attribute_not_exists({}) AND attribute_not_exists({})",
                        pk_col, sk_col
                    ))
                    .build()
                    .unwrap(),
            )
            .build();
        transact_write_items.push(primary_record_put);

        if E::is_auditable() {
            transact_write_items.push(self.change_log_put_request(new_id, entity));
        }

        log::debug!("Request: {:?}", transact_write_items);
        let response = self
            .ddb
            .transact_write_items()
            .set_transact_items(Some(transact_write_items))
            .send()
            .await;
        // TODO: Surely there's a better way to handle this.
        if let Err(err) = response {
            let service_err = err.into_service_error();
            return if let TransactWriteItemsError::TransactionCanceledException(_) = &service_err {
                Err(CreateEntityError::EntityAlreadyExists)
            } else {
                Err(CreateEntityError::CreationFailure(service_err).into())
            };
        }
        // response is Ok.
        match self.get(new_id).await {
            Ok(Some(entity)) => Ok(entity),
            Ok(None) => Err(CreateEntityError::EntityMissingAfterCreate),
            Err(err) => Err(CreateEntityError::GetFailedAfterCreate(err)),
        }
    }

    pub async fn get<I, E, Q>(&self, id: &Q) -> Result<Option<EntityAndId<I, E>>, GetEntityError>
    where
        I: EntityId<E> + Clone,
        E: Entity<I>,
        Q: EntityId<E> + Debug,
    {
        Ok(match self.get_item_attributes(id).await? {
            Some(entity_attribute_values) => {
                let result_parser = DynamoDbQueryResultParser::new(entity_attribute_values);
                // TODO: Need to figure out how to set the version here. Pass it to deserilaize?
                let entity_and_id = E::deserialize(result_parser)?;
                Some(entity_and_id)
            }
            None => None,
        })
    }

    async fn get_item_attributes<I, E, Q>(
        &self,
        id: &Q,
    ) -> Result<Option<EntityAttributeValues>, GetEntityError>
    where
        I: EntityId<E> + Clone,
        E: Entity<I>,
        Q: EntityId<E> + Debug,
    {
        let (pk_col, pk_val) = id.primary_key().into();
        let (sk_col, sk_val) = id.search_key().into();

        log::debug!("Get Id: {:?}", id);
        match self
            .ddb
            .get_item()
            .table_name(self.table_name.clone())
            .key(pk_col, pk_val)
            .key(sk_col, sk_val)
            .send()
            .await
        {
            Ok(result) => {
                // Assuming that this will always return attributes when the operation succeeds
                Ok(match result.item {
                    Some(item) => {
                        log::debug!("Found item: {:?}", item);
                        Some(item)
                    }
                    None => None,
                })
            }
            Err(err) => Err(GetEntityError::GetItemFailure(err.into_service_error()).into()),
        }
    }

    pub async fn batch_get<I, E, Q>(
        &self,
        ids: &HashSet<Q>,
    ) -> Result<Vec<EntityAndId<I, E>>, GetEntityError>
    where
        I: EntityId<E> + Clone,
        E: Entity<I>,
        Q: EntityId<E> + Debug,
    {
        // TODO: Use an actual DynamoDb batch get instead of multiple, individual gets.
        let requests = ids.into_iter().map(|id| self.get(id)).collect::<Vec<_>>();
        Ok(try_join_all(requests)
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>())
    }

    // TODO: Pagination
    // If user records are something like this:
    // * pk: user, sk: user:ID
    // This would need to list users based on something like:
    // * pk: user, sk: starts with "user:",
    // With that same user setup, if expenses are setup like:
    // * pk: expense:ID, sk: expense:ID, owner_id: user:id.
    // To list expenses for a user, you'd want something like.
    // * owner_id: user:id, pk: starts with "expense:"
    // TODO: Stream the results instead of returning them all?
    // TODO: Pass back a "next page" token.
    // TODO: Allow batch listing? This may add more complexity than it will be worth.
    /// List E records which match the provided query, Q.
    pub async fn list<I, E, Q>(&self, query: Q) -> Result<Vec<EntityAndId<I, E>>, ListEntitiesError>
    where
        I: EntityId<E> + Clone,
        E: Entity<I>,
        Q: EntityQuery<E>,
    {
        let (pk_col, pk_val) = query.primary_key().into();
        let sk_col = query.search_key().column_name();
        let key_condition_expression = format!("{} = :pk AND begins_with({}, :sk)", pk_col, sk_col);
        log::debug!("PK col: {:?}", pk_col);
        log::debug!("PK val: {:?}", pk_val);
        log::debug!("SK col: {:?}", sk_col);
        log::debug!("SK val: {}", query.search_key().fq_key());
        log::debug!("Key condition expression: {}", key_condition_expression);
        let mut request = self
            .ddb
            .query()
            .table_name(self.table_name.clone())
            .key_condition_expression(key_condition_expression)
            .expression_attribute_values(":pk", pk_val)
            .expression_attribute_values(":sk", AttributeValue::S(query.search_key().fq_key()));

        if let Some(index_name) = query.index_name() {
            request = request.index_name(index_name);
            log::debug!("Index name: {}", index_name);
        }

        if let Some(filter) = query.filter() {
            log::debug!("Filter expression: {:?}", filter.expression);
            request = request.filter_expression(filter.expression);
            for attribute_value in filter.attribute_values {
                log::debug!(
                    "Filter attribute: {:?}, and value: {:?}",
                    attribute_value.0,
                    attribute_value.1
                );
                request = request.expression_attribute_values(attribute_value.0, attribute_value.1);
            }
        }

        match request.send().await {
            Ok(result) => {
                if result.count == 0 {
                    Ok(vec![])
                } else {
                    // TODO: Pagination.
                    // let last_evaluated_key = result.last_evaluated_key;
                    let items = result.items.unwrap();
                    log::debug!("Found items: {:?}", items);
                    let entities = items
                        .into_iter()
                        .map(DynamoDbQueryResultParser::new)
                        // TODO: Need to do something better than pass the version as an argument to deserialize?
                        .map(E::deserialize)
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(entities)
                }
            }
            Err(err) => {
                log::error!("ListError: {:?}", err);
                Err(ListEntitiesError::ListError(
                    err.into_service_error().into(),
                ))
            }
        }
    }

    // TODO: Update tests to include this.
    pub async fn list_entity_history<I, E>(
        &self,
        id: &I,
    ) -> Result<Vec<EntityAttributeValues>, ListEntityHistoryError>
    where
        I: EntityId<E> + Clone + Debug,
        E: Entity<I>,
    {
        let key_condition_expression = format!("{} = :pk", PRIMARY_KEY);
        // TODO: Pagination.
        match self
            .ddb
            .query()
            .table_name(self.change_log_table_name.clone())
            .key_condition_expression(key_condition_expression)
            .expression_attribute_values(":pk", AttributeValue::S(Self::change_log_pk(id)))
            // Get items in reverse order.
            .scan_index_forward(false)
            .send()
            .await
        {
            Ok(result) => match result.items {
                Some(items) => Ok(items),
                None => Ok(vec![]),
            },
            Err(err) => Err(err.into_service_error().into()),
        }
    }

    pub async fn update<I, E>(
        &self,
        id: &I,
        entity: &E,
    ) -> Result<EntityAndId<I, E>, UpdateEntityError>
    where
        I: EntityId<E> + Clone + Debug,
        E: Entity<I>,
    {
        let (pk_col, pk_val) = id.primary_key().into();
        let (sk_col, sk_val) = id.search_key().into();

        let serialized = E::serialize(&entity);
        // TODO: If auditable, capture diff between existing and new.
        let update_expression = serialized
            .iter()
            .map(|(key, _)| format!("{} = :{}", key, key))
            .join(", ");
        // The attribute_not_exists part is for backward compatibility, when the entity's version
        // has not yet been stored (i.e. was created before versioning existed). If we delete all
        // data and start from scratch, or entity versions are written for all entities in the DB,
        // then that part can be removed.
        let condition_expression = format!(
            "attribute_exists({}) AND attribute_exists({}) AND (entity_version = :original_entity_version OR attribute_not_exists({}))",
            pk_col, sk_col,
            ENTITY_VERSION_KEY,
        );
        let mut expression_attribute_values = serialized
            .into_iter()
            .map(|(key, value)| (format!(":{}", key), value))
            .collect::<HashMap<_, _>>();
        expression_attribute_values.insert(
            ":original_entity_version".to_string(),
            AttributeValue::N(entity.version().to_string()),
        );
        log::debug!("Update expression: {}", update_expression);
        log::debug!(
            "Update expression attribute values: {:?}",
            expression_attribute_values
        );
        let update_item = Update::builder()
            .table_name(self.table_name.clone())
            .key(pk_col.clone(), pk_val)
            .key(sk_col.clone(), sk_val)
            .update_expression(format!("SET {}", update_expression))
            .set_expression_attribute_values(Some(expression_attribute_values))
            .condition_expression(condition_expression)
            .build()
            .unwrap();
        log::debug!("Update keys: {:?}", update_item.key);

        let mut transact_write_items = vec![];
        transact_write_items.push(TransactWriteItem::builder().update(update_item).build());

        if E::is_auditable() {
            transact_write_items.push(self.change_log_put_request(id, entity));
        }

        match self
            .ddb
            .transact_write_items()
            .set_transact_items(Some(transact_write_items))
            .send()
            .await
        {
            Ok(_) => match self.get(id).await {
                Ok(result) => Ok(result.unwrap()),
                Err(err) => Err(err.into()),
            },
            Err(err) => match err.into_service_error() {
                TransactWriteItemsError::TransactionCanceledException(_) => {
                    Err(UpdateEntityError::ConditionalCheckFailed)
                }
                // This is a catch-all. It may be worthwhile to break these out further at some point.
                err => Err(UpdateEntityError::UpdateFailure(err).into()),
            },
        }
    }

    pub async fn delete<I, E>(&self, id: &I) -> Result<(), DeleteEntityError>
    where
    // E: SerializableEntity<E> + DeserializableEntity<I, E>,
        I: EntityId<E> + Clone,
    {
        let (pk_col, pk_val) = id.primary_key().into();
        let (sk_col, sk_val) = id.search_key().into();

        let delete_item = Delete::builder()
            .table_name(self.table_name.clone())
            .key(pk_col.clone(), pk_val)
            .key(sk_col.clone(), sk_val)
            .condition_expression(format!(
                "attribute_exists({}) AND attribute_exists({})",
                pk_col, sk_col
            ))
            .build()
            .unwrap();
        let write_item = TransactWriteItem::builder().delete(delete_item).build();
        let response = self
            .ddb
            .transact_write_items()
            .transact_items(write_item)
            .send()
            .await;
        if let Err(err) = response {
            let service_err = err.into_service_error();
            if let TransactWriteItemsError::TransactionCanceledException(_) = &service_err {
                return Err(DeleteEntityError::NoSuchEntity);
            } else {
                return Err(DeleteEntityError::DeleteFailure(service_err).into());
            }
        }
        Ok(())
    }

    pub async fn aws_config_for_local_stack() -> SdkConfig {
        aws_config::load_from_env()
            .await
            .to_builder()
            .endpoint_url("http://localhost:4566")
            .build()
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use aws_config::SdkConfig;
    use aws_sdk_dynamodb::operation::create_table::CreateTableError;
    use aws_sdk_dynamodb::operation::delete_table::DeleteTableError;
    use aws_sdk_dynamodb::operation::describe_table::DescribeTableError;
    use aws_sdk_dynamodb::types::{
        AttributeDefinition, AttributeValue, BillingMode, GlobalSecondaryIndex, KeySchemaElement,
        KeyType, ScalarAttributeType,
    };
    use aws_sdk_dynamodb::Client;
    use rand::rngs::ThreadRng;
    use rand::Rng;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;
    use thiserror::Error;
    use uuid::Uuid;

    pub async fn for_local_stack(
        config: &SdkConfig,
        indices: Option<Vec<GlobalSecondaryIndex>>,
    ) -> DynamoDbModelClient {
        let mut test_helper = DynamoDbTestClient::new(config);
        let table_name = test_helper.prepare_table(indices).await.unwrap();
        let change_log_table_name = test_helper.prepare_change_log_table().await.unwrap();
        DynamoDbModelClient::new(test_helper.ddb(), table_name, change_log_table_name)
    }

    #[derive(Debug, Error)]
    pub enum DynamoDbTestClientError {
        #[error(transparent)]
        CreateTableError(#[from] CreateTableError),
        #[error(transparent)]
        DeleteTableError(#[from] DeleteTableError),
        #[error(transparent)]
        GetTableStatusError(#[from] DescribeTableError),
    }

    pub struct DynamoDbTestClient {
        ddb: Arc<Client>,
        rng: ThreadRng,
    }

    impl DynamoDbTestClient {
        pub fn new(config: &SdkConfig) -> Self {
            Self {
                ddb: Arc::new(Client::new(&config)),
                rng: rand::rng(),
            }
        }

        pub fn ddb(&self) -> &Arc<Client> {
            &self.ddb
        }

        async fn generate_table_name(&mut self) -> Result<String, DynamoDbTestClientError> {
            // Find a table that doesn't already exist.
            loop {
                let table_name = format!("testTable_{:0>6}", self.rng.random_range(0..=999999));
                if !self.does_table_exist(&table_name).await? {
                    return Ok(table_name);
                }
            }
        }

        pub async fn prepare_table(
            &mut self,
            indices: Option<Vec<GlobalSecondaryIndex>>,
        ) -> Result<String, DynamoDbTestClientError> {
            // TODO: This doesn't guarantee no collisions.
            let table_name = self.generate_table_name().await?;

            let attribute_definitions = indices
                .iter()
                .flatten()
                .map(|gsi| gsi.key_schema.clone())
                .flatten()
                .filter(|ks| ks.attribute_name != PRIMARY_KEY && ks.attribute_name() != SEARCH_KEY)
                .map(|ks| {
                    (
                        ks.attribute_name.clone(),
                        AttributeDefinition::builder()
                            .attribute_name(ks.attribute_name)
                            // TODO: Don't assume this is a String.
                            .attribute_type(ScalarAttributeType::S)
                            .build()
                            .unwrap(),
                    )
                })
                // Will dedupe by key. This can be helpful if multiple indices use the same key.
                .collect::<HashMap<_, _>>()
                .into_iter()
                .map(|entry| entry.1)
                .collect::<Vec<_>>();

            match self
                .ddb
                .create_table()
                .table_name(table_name.clone())
                .set_attribute_definitions(Some(attribute_definitions))
                .key_schema(
                    KeySchemaElement::builder()
                        .attribute_name(PRIMARY_KEY)
                        .key_type(KeyType::Hash)
                        .build()
                        .unwrap(),
                )
                .set_global_secondary_indexes(indices)
                .key_schema(
                    KeySchemaElement::builder()
                        .attribute_name(SEARCH_KEY)
                        .key_type(KeyType::Range)
                        .build()
                        .unwrap(),
                )
                .attribute_definitions(
                    AttributeDefinition::builder()
                        .attribute_name(PRIMARY_KEY)
                        .attribute_type(ScalarAttributeType::S)
                        .build()
                        .unwrap(),
                )
                .attribute_definitions(
                    AttributeDefinition::builder()
                        .attribute_name(SEARCH_KEY)
                        .attribute_type(ScalarAttributeType::S)
                        .build()
                        .unwrap(),
                )
                .billing_mode(BillingMode::PayPerRequest)
                .send()
                .await
            {
                Ok(_) => (),
                Err(err) => return Err(err.into_service_error().into()),
            };

            // Wait for the deletion to complete.
            loop {
                log::info!("Waiting for table {} to be created.", table_name);
                async_std::task::sleep(Duration::from_secs(2)).await;
                if self.does_table_exist(&table_name).await? {
                    break;
                }
            }

            Ok(table_name)
        }

        pub async fn prepare_change_log_table(
            &mut self,
        ) -> Result<String, DynamoDbTestClientError> {
            let table_name = self.generate_table_name().await?;

            match self
                .ddb
                .create_table()
                .table_name(table_name.clone())
                .key_schema(
                    KeySchemaElement::builder()
                        .attribute_name(PRIMARY_KEY)
                        .key_type(KeyType::Hash)
                        .build()
                        .unwrap(),
                )
                .key_schema(
                    KeySchemaElement::builder()
                        .attribute_name(ENTITY_VERSION_KEY)
                        .key_type(KeyType::Range)
                        .build()
                        .unwrap(),
                )
                .attribute_definitions(
                    AttributeDefinition::builder()
                        .attribute_name(PRIMARY_KEY)
                        .attribute_type(ScalarAttributeType::S)
                        .build()
                        .unwrap(),
                )
                .attribute_definitions(
                    AttributeDefinition::builder()
                        .attribute_name(ENTITY_VERSION_KEY)
                        .attribute_type(ScalarAttributeType::N)
                        .build()
                        .unwrap(),
                )
                .billing_mode(BillingMode::PayPerRequest)
                .send()
                .await
            {
                Ok(_) => (),
                Err(err) => return Err(err.into_service_error().into()),
            };

            // Wait for the deletion to complete.
            loop {
                log::info!("Waiting for table {} to be created.", table_name);
                async_std::task::sleep(Duration::from_secs(2)).await;
                if self.does_table_exist(&table_name).await? {
                    break;
                }
            }

            Ok(table_name)
        }

        pub async fn delete_table(
            &self,
            table_name: &String,
        ) -> Result<(), DynamoDbTestClientError> {
            if self.does_table_exist(table_name).await? {
                log::debug!("Table exists. Trying to deleted it..");
                // The table exists, so delete it first.
                let _ = match self.ddb.delete_table().table_name(table_name).send().await {
                    Ok(result) => result.table_description.unwrap(),
                    Err(err) => return Err(err.into_service_error().into()),
                };

                // Wait for the deletion to complete.
                loop {
                    log::info!("Waiting for table {} to be delated.", table_name);
                    async_std::task::sleep(Duration::from_secs(2)).await;
                    if !self.does_table_exist(table_name).await? {
                        break;
                    }
                }
            } else {
                log::debug!("Table doesn't exist so no need to deleted it.");
            }

            Ok(())
        }

        pub async fn does_table_exist(
            &self,
            table_name: &String,
        ) -> Result<bool, DynamoDbTestClientError> {
            match self
                .ddb
                .describe_table()
                .table_name(table_name.clone())
                .send()
                .await
            {
                Ok(_) => Ok(true),
                Err(err) => {
                    let describe_table_error = err.into_service_error();
                    match describe_table_error {
                        DescribeTableError::ResourceNotFoundException(_) => Ok(false),
                        _ => panic!("Unable to determine if test table exists."),
                    }
                }
            }
        }
    }

    const TEST_ENTITY_NAME: &str = "test_entity";
    const TEST_SUB_ENTITY_NAME: &str = "sub_entity";

    mod test_model_keys {
        pub const NAME: &str = "test_entity_name";
    }

    #[derive(Clone, Debug)]
    struct TestEntityId {
        id: String,
        sub_id: String,
    }

    impl TestEntityId {
        fn new(id: String) -> Self {
            Self {
                id,
                sub_id: Uuid::new_v4().to_string(),
            }
        }

        fn new_sub_entity(&self) -> Self {
            TestEntityId::new(self.id.clone())
        }
    }

    impl EntityId<TestEntity> for TestEntityId {
        fn primary_key(&self) -> EntityKey {
            EntityKey::new(TEST_ENTITY_NAME, self.id.clone(), PRIMARY_KEY)
        }
        fn search_key(&self) -> EntityKey {
            EntityKey::new(TEST_SUB_ENTITY_NAME, self.sub_id.clone(), SEARCH_KEY)
        }
    }

    impl TryFrom<DynamoDbQueryResultParser> for TestEntityId {
        type Error = DynamoDbQueryResultParserError;
        fn try_from(parser: DynamoDbQueryResultParser) -> Result<Self, Self::Error> {
            let id = parser.as_entity_key(PRIMARY_KEY, TEST_ENTITY_NAME)?;
            let sub_id = parser.as_entity_key(SEARCH_KEY, TEST_SUB_ENTITY_NAME)?;
            Ok(Self {
                id: id.id.unwrap(),
                sub_id: sub_id.id.unwrap(),
            })
        }
    }

    #[derive(Debug)]
    struct TestEntity {
        name: String,
        version: EntityVersion,
    }

    impl Entity<TestEntityId> for TestEntity {
        fn is_auditable() -> bool {
            true
        }
        fn version(&self) -> EntityVersion {
            self.version
        }

        fn serialize(entity: &Self) -> EntityAttributeValues {
            let mut record = HashMap::new();
            record.insert(
                ENTITY_VERSION_KEY.into(),
                AttributeValue::N((entity.version() + 1).to_string()),
            );
            record.insert(
                test_model_keys::NAME.into(),
                AttributeValue::S(entity.name.clone()),
            );
            record
        }

        fn deserialize(
            parser: DynamoDbQueryResultParser,
        ) -> Result<EntityAndId<TestEntityId, Self>, DynamoDbQueryResultParserError> {
            let name = parser.as_s(test_model_keys::NAME)?;
            let version = parser.entity_version()?;
            let id = parser.try_into()?;
            let test_entity = TestEntity { name, version };
            Ok(EntityAndId::new(id, test_entity))
        }
    }

    struct TestSubEntityQuery {
        id: String,
    }

    impl EntityQuery<TestEntity> for TestSubEntityQuery {
        fn primary_key(&self) -> EntityKey {
            EntityKey::new(TEST_ENTITY_NAME, self.id.clone(), PRIMARY_KEY)
        }

        fn search_key(&self) -> EntityKey {
            EntityKey::new_listable(TEST_SUB_ENTITY_NAME, SEARCH_KEY)
        }
    }

    async fn create_entity(
        client: &DynamoDbModelClient,
        model_id: &TestEntityId,
    ) -> EntityAndId<TestEntityId, TestEntity> {
        let model = TestEntity {
            version: ENTITY_INITIAL_VERSION,
            name: "some_key".to_string(),
        };
        client
            .create(model_id, &model)
            .await
            .unwrap_or_else(|err| panic!("Create entity failure: {:?}", err))
    }

    fn create_id() -> TestEntityId {
        TestEntityId::new(Uuid::new_v4().to_string())
    }

    mod entity_key {
        use crate::EntityKey;

        #[test]
        fn from_string_valid_result() {
            match EntityKey::from_string("type_", &"type_|id".into()) {
                Ok(result) => assert_eq!("id", result),
                Err(err) => panic!("Didn't get back a proper entity key id: {:?}", err),
            }
        }
    }

    async fn setup() -> DynamoDbModelClient {
        let config = DynamoDbModelClient::aws_config_for_local_stack().await;
        for_local_stack(&config, None).await
    }

    #[tokio::test]
    async fn create_new() {
        let client = setup().await;
        let new_id = create_id();
        create_entity(&client, &new_id).await;
    }

    #[tokio::test]
    async fn create_existing_fail() {
        let client = setup().await;
        let entity_id = create_id();
        let entity = TestEntity {
            name: "some_key".to_string(),
            version: ENTITY_INITIAL_VERSION,
        };
        client
            .create(&entity_id, &entity)
            .await
            .unwrap_or_else(|err| panic!("Create entity failure: {:?}", err));
        match client.create(&entity_id, &entity).await {
            Ok(_) => panic!("Expected a failure to occur."),
            Err(CreateEntityError::EntityAlreadyExists) => (),
            Err(err) => panic!("Unexpected failure occurred: {:?}", err),
        };
    }

    #[tokio::test]
    async fn get_existing() {
        let client = setup().await;
        let entity_id = create_id();
        create_entity(&client, &entity_id).await;

        match client.get(&entity_id).await {
            Ok(result) => println!("Successful request: {:?}", result),
            Err(err) => panic!("Unable to get created entity: {:?}", err),
        };
    }

    #[tokio::test]
    async fn delete_nonexistent_fails() {
        let client = setup().await;
        let entity_id = create_id();

        match client.get(&entity_id).await {
            Ok(Some(_)) => panic!("Didn't expect entity to exist: {:?}", entity_id),
            Ok(None) => (),
            Err(err) => panic!("Unable to execute get call: {:?}", err),
        };

        match client.delete(&entity_id).await {
            Ok(_) => panic!("Didn't expect an ok response."),
            Err(DeleteEntityError::NoSuchEntity) => (),
            Err(err) => panic!("Unexpected error trying to delete entity: {:?}", err),
        }
    }

    #[tokio::test]
    async fn delete_existing_successfully_deleted() {
        let client = setup().await;
        let entity_id = create_id();
        create_entity(&client, &entity_id).await;

        match client.get(&entity_id).await {
            Ok(result) => println!("Successful request: {:?}", result),
            Err(err) => panic!("Unable to get created entity: {:?}", err),
        };

        match client.delete(&entity_id).await {
            Ok(_) => (),
            Err(err) => panic!("Failed to delete the entity: {:?}", err),
        };

        match client.get(&entity_id).await {
            Ok(None) => (),
            Ok(Some(entity)) => panic!("Didn't expect a value to be returned: {:?}", entity),
            Err(err) => panic!("Unable to get created entity: {:?}", err),
        };
    }

    #[tokio::test]
    async fn list_no_entities_returns_empty_vector() {
        let client = setup().await;
        let entity_id = create_id();
        let query = TestSubEntityQuery { id: entity_id.id };
        match client.list(query).await {
            Ok(result) => assert_eq!(true, result.is_empty()),
            Err(err) => panic!("Failed to query table: {:?}", err),
        }
    }

    #[tokio::test]
    async fn list_existing_entities_returns_entities_for_job() {
        let client = setup().await;
        let entity_id = create_id();
        let query = TestSubEntityQuery {
            id: entity_id.id.clone(),
        };
        create_entity(&client, &entity_id).await;
        let sub_entity = entity_id.new_sub_entity();
        create_entity(&client, &sub_entity).await;
        match client.list(query).await {
            Ok(result) => assert_eq!(2, result.len()),
            Err(err) => panic!("Failed to query table: {:?}", err),
        }
    }

    // TODO: Move this to a change log-specific test module.
    fn assert_key_and_value(
        attribute_values: &EntityAttributeValues,
        key: impl Into<String> + Sized,
        expected_value: impl Into<String> + Sized,
    ) {
        let value = attribute_values
            .get(&key.into())
            .expect(
                format!(
                    "Expected value to be present for key {}.",
                    test_model_keys::NAME.to_string()
                )
                    .as_str(),
            )
            .as_s()
            .unwrap();

        assert_eq!(expected_value.into(), *value);
    }

    #[tokio::test]
    async fn update_existing_succeeds() {
        let client = setup().await;
        let new_id = create_id();
        let entity_and_id = create_entity(&client, &new_id).await;
        let (id, mut entity) = entity_and_id.decompose();
        assert_eq!(1, entity.version);

        // Validate single history value.
        let history = client
            .list_entity_history(&id)
            .await
            .expect("Expected valid history result.");
        assert_eq!(1, history.len());

        let history_entry = history.get(0).expect("Expected history entry.");
        assert_key_and_value(&history_entry, test_model_keys::NAME, "some_key");

        let updated_name = "UpdatedName".to_string();
        entity.name = updated_name.clone();
        let updated_entity_and_id = client.update(&id, &entity).await.unwrap();
        let (_, updated_entity) = updated_entity_and_id.decompose();
        assert_eq!(updated_name, updated_entity.name);
        assert_eq!(2, updated_entity.version);
        let (_, gotten_entity) = client.get(&id).await.unwrap().unwrap().decompose();
        assert_eq!(updated_name, gotten_entity.name);

        // Validate multiple history values.
        let history = client
            .list_entity_history(&id)
            .await
            .expect("Expected valid history result.");
        assert_eq!(2, history.len());
        let first_history_entry = history.get(0).expect("Expected history entry.");
        assert_key_and_value(&first_history_entry, test_model_keys::NAME, updated_name);
        let second_history_entry = history.get(1).expect("Expected history entry.");
        assert_key_and_value(&second_history_entry, test_model_keys::NAME, "some_key");
    }

    #[tokio::test]
    async fn update_non_existing_fails() {
        let client = setup().await;
        let new_id = create_id();
        let entity = TestEntity {
            name: "Entity Name".to_string(),
            version: ENTITY_INITIAL_VERSION,
        };
        match client.update(&new_id, &entity).await {
            Ok(_) => panic!("Didn't expect an entity to be returned."),
            Err(UpdateEntityError::ConditionalCheckFailed) => (),
            _ => panic!("Unexpected error occurred."),
        }
    }
}