#[cfg(test)]
pub mod tests {

    use dynamo_compose::prelude::*;
    use dynamo_compose::testing::prelude::*;
    use aws_sdk_dynamodb::types::{
        AttributeValue
    };
    use uuid::Uuid;
    use dynamo_compose::client::ListEntitiesRequest;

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

        fn deserialize(parser: &DynamoDbQueryResultParser) -> Result<Self, DynamoDbQueryResultParserError> {
            Ok(TestEntityId::try_from(parser)?)
        }
    }

    impl TryFrom<&DynamoDbQueryResultParser> for TestEntityId {
        type Error = DynamoDbQueryResultParserError;
        fn try_from(parser: &DynamoDbQueryResultParser) -> Result<Self, Self::Error> {
            let id = parser.as_entity_key(PRIMARY_KEY, TEST_ENTITY_NAME)?;
            let sub_id = parser.as_entity_key(SEARCH_KEY, TEST_SUB_ENTITY_NAME)?;
            Ok(Self {
                id: id.id().as_ref().unwrap().clone(),
                sub_id: sub_id.id().as_ref().unwrap().clone(),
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
            let mut record = EntityAttributeValues::new();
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
            parser: &DynamoDbQueryResultParser,
        ) -> Result<Self, DynamoDbQueryResultParserError> {
            let name = parser.as_s(test_model_keys::NAME)?;
            let version = parser.entity_version()?;
            let test_entity = TestEntity { name, version };
            Ok(test_entity)
        }
    }

    #[derive(Clone, Debug)]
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
        use super::*;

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
        let request = ListEntitiesRequest::new(query, None);
        match client.list(request).await {
            Ok(result) => assert_eq!(true, result.entities.is_empty()),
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
        let request = ListEntitiesRequest::new(query, None);
        match client.list(request).await {
            Ok(result) => assert_eq!(2, result.entities.len()),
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