pub mod error;

use crate::{
    EntityAttributeValues, EntityKey, EntityVersion, ENTITY_INITIAL_VERSION, ENTITY_VERSION_KEY,
};
use prelude::*;
use std::str::FromStr;
use time::OffsetDateTime;

pub mod prelude {
    pub use super::error::prelude::*;
    pub use super::DynamoDbQueryResultParser;
}

// This is purposely kept out of the prelude in order to prevent name clashes.
use error::DynamoDbQueryResultParserError::*;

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
        match self.as_option_entity_key(key, expected_entity_type) {
            Ok(Some(value)) => Ok(value),
            Ok(None) => Err(IncorrectTypeForKey { key }),
            Err(err) => Err(err),
        }
    }

    pub fn as_option_entity_key(
        &self,
        key: &'static str,
        expected_entity_type: &'static str,
    ) -> Result<Option<EntityKey>, DynamoDbQueryResultParserError> {
        match self.as_option_s(key)? {
            Some(value) => match EntityKey::from_string(expected_entity_type, &value) {
                Ok(id) => Ok(Some(EntityKey::new(expected_entity_type, id, key))),
                Err(_) => Err(IncorrectTypeForKey { key }),
            },
            None => Ok(None)
        }
    }

    pub fn as_s(&self, key: &'static str) -> Result<String, DynamoDbQueryResultParserError> {
        match self.as_option_s(key) {
            Ok(Some(value)) => Ok(value),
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
