pub mod client;

// #[cfg(feature = "testing")]
pub mod testing;

use aws_sdk_dynamodb::types::AttributeValue;
use prelude::*;
use regex::Regex;
use serde::Serialize;
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::OnceLock;
use thiserror::Error;

pub mod prelude {
    pub use super::client::prelude::*;
    pub use super::Entity;
    pub use super::EntityAndId;
    pub use super::EntityAttributeValues;
    pub use super::EntityId;
    pub use super::EntityKey;
    pub use super::EntityQuery;
    pub use super::EntityVersion;
    pub use super::QueryFilter;
    pub use super::ENTITY_INITIAL_VERSION;
    pub use super::ENTITY_VERSION_KEY;
    pub use super::PRIMARY_KEY;
    pub use super::SEARCH_KEY;

    pub use super::EntityParseError;
}

pub const PRIMARY_KEY: &str = "pk";
pub const SEARCH_KEY: &str = "sk";
pub const ENTITY_VERSION_KEY: &str = "entity_version";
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

#[cfg(test)]
pub mod tests {
    use super::*;
    use super::testing::prelude::*;
    use aws_sdk_dynamodb::types::{
        AttributeValue
    };
    use std::collections::HashMap;
    use uuid::Uuid;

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
