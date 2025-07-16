#[cfg(feature = "runtime")]
pub mod client;

#[cfg(all(feature = "testing", feature = "runtime"))]
pub mod testing;


#[cfg(feature = "runtime")]
use client::parser::prelude::*;

use serde::Serialize;
use std::collections::HashMap;
use std::fmt::Debug;
#[cfg(feature = "runtime")]
use aws_sdk_dynamodb::types::AttributeValue;
#[cfg(feature = "runtime")]
use regex::Regex;
#[cfg(feature = "runtime")]
use std::sync::OnceLock;

#[cfg(feature = "runtime")]
use std::time::{Duration, SystemTime, UNIX_EPOCH};
#[cfg(feature = "runtime")]
use thiserror::Error;

pub mod prelude {
    #[cfg(feature = "runtime")]
    pub use super::client::prelude::*;


    pub use super::Entity;
    pub use super::EntityAndId;
    pub use super::EntityAttributeValues;
    pub use super::EntityId;
    pub use super::EntityKey;
    #[cfg(feature = "runtime")]
    pub use super::EntityQuery;
    pub use super::EntityVersion;
    #[cfg(feature = "runtime")]
    pub use super::QueryFilter;
    pub use super::ENTITY_INITIAL_VERSION;
    pub use super::ENTITY_VERSION_KEY;
    pub use super::PRIMARY_KEY;
    pub use super::SEARCH_KEY;

    pub use super::EntityParseError;
}

pub const PRIMARY_KEY: &str = "pk";
pub const SEARCH_KEY: &str = "sk";
pub const ENTITY_KEY_SEPARATOR: &str = "|";
pub const ENTITY_VERSION_KEY: &str = "entity_version";

#[cfg(feature = "runtime")]
const ENTITY_KEY_PATTERN: &str = "^([a-z_]+)\\|(.*)";
#[cfg(feature = "runtime")]
const EXPECTED_ENTITY_KEY_PATTERN_CAPTURE_COUNT: usize = 3;
#[cfg(feature = "runtime")]
pub type EntityAttributeValues = HashMap<String, AttributeValue>;
#[cfg(not(feature = "runtime"))]
pub type EntityAttributeValues = HashMap<String, String>; // Simplified type for models-only feature

#[cfg(feature = "models")]
pub const ENTITY_VERSION_ATTRIBUTE_NAME: &str = "entity_version";
#[cfg(feature = "runtime")]
pub const ENTITY_TYPE_ATTRIBUTE_NAME: &str = "entity_type";
pub const TTL_ATTRIBUTE_NAME: &str = "expires_at";

#[cfg(feature = "runtime")]
pub fn generate_ttl_with_duration(duration: &Duration) -> u64 {
    use std::ops::Add;

    log::debug!("Duration: {:?}", duration);
    let now = SystemTime::now();
    log::debug!("Now: {:?}", now);
    let ttl = SystemTime::now()
        .add(duration.clone())
        .duration_since(UNIX_EPOCH)
        .unwrap();
    log::debug!("Calculated TTL: {:?}", ttl);
    ttl.as_secs()
}

#[cfg(feature = "runtime")]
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

#[cfg(not(feature = "runtime"))]
#[derive(Debug)]
pub enum EntityParseError {
    PatternMismatch,
    MatchingError,
    EntityTypeMismatch {
        expected: &'static str,
        actual: String,
    },
}

#[derive(Clone, Debug)]
pub struct EntityKey {
    id: Option<String>,
    entity_type: &'static str,
    column_name: &'static str,
}

impl EntityKey {
    pub fn fq_key_for(entity_type: &'static str, id: &String) -> String {
        format!("{}{}{}", entity_type, ENTITY_KEY_SEPARATOR, id)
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

    #[cfg(feature = "runtime")]
    fn entity_key_pattern() -> &'static Regex {
        static INSTANCE: OnceLock<Regex> = OnceLock::new();
        INSTANCE.get_or_init(|| Regex::new(ENTITY_KEY_PATTERN).unwrap())
    }

    #[cfg(feature = "runtime")]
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

    #[cfg(not(feature = "runtime"))]
    pub fn from_string<'a>(
        expected_entity_type: &'static str,
        entity_key_str: &String,
    ) -> Result<String, EntityParseError> {
        // Simple implementation for models-only feature
        // Just check if the string starts with the expected entity type and separator
        let prefix = format!("{}{}", expected_entity_type, ENTITY_KEY_SEPARATOR);
        if entity_key_str.starts_with(&prefix) {
            let id = entity_key_str[prefix.len()..].to_string();
            Ok(id)
        } else {
            // Try to extract the entity type for a better error message
            if let Some(separator_pos) = entity_key_str.find(ENTITY_KEY_SEPARATOR) {
                let captured_entity_type = entity_key_str[0..separator_pos].to_string();
                Err(EntityParseError::EntityTypeMismatch {
                    expected: expected_entity_type,
                    actual: captured_entity_type,
                })
            } else {
                Err(EntityParseError::PatternMismatch)
            }
        }
    }
}

#[cfg(feature = "runtime")]
impl Into<(String, AttributeValue)> for EntityKey {
    fn into(self) -> (String, AttributeValue) {
        (self.column_name.into(), AttributeValue::S(self.fq_key()))
    }
}

#[cfg(not(feature = "runtime"))]
impl Into<(String, String)> for EntityKey {
    fn into(self) -> (String, String) {
        (self.column_name.into(), self.fq_key())
    }
}

// This can't be used for both single gets and multiple queries because gets don't take an index.
// TODO: Make this implement TryFrom<DynamoDbQueryResultParser, DynamoDbQueryResultParserError> instead of a specific deserialize method.
// Since the error isn't part of the trait requirement, I don't think this will work.
// TODO: Could something similar be done for the serialize bit?
pub trait EntityId<E>: Clone + Debug
where E: Entity<Self>
{
    fn primary_key(&self) -> EntityKey;
    fn search_key(&self) -> EntityKey;

    #[cfg(feature = "runtime")]
    /// Deserialize Dynamo DB AttributeValues into an instance of this EntityId.
    fn deserialize(
        parser: &DynamoDbQueryResultParser,
        // This returns the id and entity because it's used for both get and list operations.
    ) -> Result<Self, DynamoDbQueryResultParserError>;
}

#[cfg(feature = "runtime")]
#[derive(Debug)]
pub struct QueryFilter {
    expression: String,
    attribute_values: EntityAttributeValues,
}

#[cfg(feature = "runtime")]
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


#[cfg(feature = "runtime")]
pub trait EntityQuery<E>: Clone + Debug {
    fn primary_key(&self) -> EntityKey;
    // TODO: Make this optional so that multiple, related entity types can be queried at the same time.
    // For example, an ExpenseCategory and its approvers.
    fn search_key(&self) -> EntityKey;
    fn index_name(&self) -> Option<&'static str> {
        None
    }
    // TODO: Update to allow optional response count minimum.
    // When filtering, it's possible that no entities will be returned in a page, though a last
    // evaluated key will be returned. This option would cause queries to be executed until this
    // minimum count is met, or no more pages exist, which ever comes first.
    // QueryFilter will need to be replaced with a struct that's defined in this library to capture
    // both the filter and the new option (and any other future details) described above.
    #[cfg(feature = "runtime")]
    fn filter(&self) -> Option<QueryFilter> {
        None
    }

    #[cfg(not(feature = "runtime"))]
    fn filter(&self) -> Option<QueryFilter> {
        None
    }
}

#[cfg(feature = "models")]
pub type EntityVersion = u16;

#[cfg(feature = "models")]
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

    #[cfg(feature = "runtime")]
    /// Serialize this Entity into Dynamo DB AttributeValues for persistence into the database.
    // TODO: This can probably be eliminated with the use of macros.
    fn serialize(_: &Self) -> EntityAttributeValues {
        EntityAttributeValues::new()
    }

    #[cfg(feature = "runtime")]
    /// Deserialize Dynamo DB AttributeValues into an instance of this Entity. All implementations
    /// need to read the Entity's version number using DynamoDbQueryResultParser::entity_version().
    fn deserialize(
        parser: &DynamoDbQueryResultParser,
    ) -> Result<Self, DynamoDbQueryResultParserError>;
}

#[derive(Debug, Serialize)]
pub struct EntityAndId<I, E>
where
    I: EntityId<E>,
    E: Entity<I>,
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

    #[cfg(feature = "runtime")]
    pub fn deserialize(
        parser: &DynamoDbQueryResultParser,
        // This returns the id and entity because it's used for both get and list operations.
    ) -> Result<Self, DynamoDbQueryResultParserError> {
        Ok(EntityAndId::new(I::deserialize(parser)?, E::deserialize(parser)?))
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
