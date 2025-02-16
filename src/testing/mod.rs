use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use aws_config::SdkConfig;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::operation::create_table::CreateTableError;
use aws_sdk_dynamodb::operation::delete_table::DeleteTableError;
use aws_sdk_dynamodb::operation::describe_table::DescribeTableError;
use aws_sdk_dynamodb::types::{AttributeDefinition, BillingMode, GlobalSecondaryIndex, KeySchemaElement, KeyType, ScalarAttributeType};
use rand::Rng;
use rand::rngs::ThreadRng;
use thiserror::Error;
use crate::client::DynamoDbModelClient;
use crate::{ENTITY_VERSION_KEY, PRIMARY_KEY, SEARCH_KEY};

pub mod prelude {
    pub use super::for_local_stack;
    pub use super::DynamoDbTestClient;
    pub use super::DynamoDbTestClientError;
}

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