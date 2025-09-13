pub mod error;
pub mod parser;

use crate::prelude::*;
use aws_config::SdkConfig;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::types::{AttributeValue, Delete, Put, TransactWriteItem, Update};
use aws_sdk_dynamodb::Client;
use futures::future::try_join_all;
use itertools::Itertools;
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::Arc;
use time::OffsetDateTime;

pub mod prelude {
    pub use super::error::prelude::*;
    pub use super::parser::prelude::*;
    pub use super::DynamoDbModelClient;
}

use prelude::*;
use crate::ENTITY_KEY_SEPARATOR;

const ENTITY_CHANGE_LOG: &str = "change_log";
const ENTITY_UPDATED_AT: &str = "entity_updated_at";

/// A wrapper for a DynamoDb client that provides more streamlined, entity-based access to data
/// in DynamoDB tabels.
pub struct DynamoDbModelClient {
    ddb: Arc<Client>,
    table_name: String,
    change_log_table_name: String,
}

#[derive(Debug)]
pub struct ListEntitiesRequest<I, E, Q>
where
    I: EntityId<E>,
    E: Entity<I>,
    Q: EntityQuery<E>,
{
    e: PhantomData<E>,
    pub query: Q,
    pub last_entity_id: Option<I>,
}

impl<I, E, Q> Clone for ListEntitiesRequest<I, E, Q>
where
    I: EntityId<E>,
    E: Entity<I>,
    Q: EntityQuery<E>,
{
    fn clone(&self) -> Self {
        Self {
            e: PhantomData::default(),
            query: self.query.clone(),
            last_entity_id: self.last_entity_id.clone(),
        }
    }
}

impl<I, E, Q> ListEntitiesRequest<I, E, Q>
where
    I: EntityId<E>,
    E: Entity<I>,
    Q: EntityQuery<E>,
{
    pub fn new(query: Q, last_entity_id: Option<I>) -> Self {
        Self {
            e: PhantomData::default(),
            query,
            last_entity_id,
        }
    }
}

#[derive(Debug)]
pub struct ListEntitiesResponse<I, E, Q>
where
    I: EntityId<E>,
    E: Entity<I>,
    Q: EntityQuery<E>,
{
    pub original_request: ListEntitiesRequest<I, E, Q>,
    pub entities: Vec<EntityAndId<I, E>>,
    pub last_entity_id: Option<I>,
}

impl<I, E, Q> ListEntitiesResponse<I, E, Q>
where
    I: EntityId<E>,
    E: Entity<I>,
    Q: EntityQuery<E>,
{
    pub fn new(entities: Vec<EntityAndId<I, E>>, last_entity_id: Option<I>, original_request: ListEntitiesRequest<I, E, Q>) -> Self {
        Self {
            entities,
            last_entity_id,
            original_request,
        }
    }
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
        I: EntityId<E>,
        E: Entity<I>,
    {
        format!(
            "{}{}{}/{}",
            ENTITY_CHANGE_LOG,
            ENTITY_KEY_SEPARATOR,
            id.primary_key().fq_key(),
            id.search_key().fq_key()
        )
    }

    fn change_log_put_request<I, E>(&self, id: &I, entity: &E) -> TransactWriteItem
    where
        I: EntityId<E>,
        E: Entity<I>,
    {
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
        I: EntityId<E>,
        E: Entity<I>,
    {
        log::debug!("Create id: {:?}", new_id);

        let serialized_entity = E::serialize(&entity);
        log::debug!("Serialized entity: {:?}", serialized_entity);
        let (pk_col, pk_val) = new_id.primary_key().into();
        let (sk_col, sk_val) = new_id.search_key().into();
        log::debug!("PK: col: {:?}, val: {:?}", pk_col, pk_val);
        log::debug!("SK: col: {:?}, val: {:?}", sk_col, sk_val);

        let mut transact_write_items = vec![];

        let primary_record_put = TransactWriteItem::builder()
            .put(
                Put::builder()
                    .table_name(self.table_name.clone())
                    .set_item(Some(serialized_entity))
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

    pub async fn get<I, E>(&self, id: &I) -> Result<Option<EntityAndId<I, E>>, GetEntityError>
    where
        I: EntityId<E>,
        E: Entity<I>,
    {
        Ok(match self.get_item_attributes(id).await? {
            Some(entity_attribute_values) => {
                let result_parser = DynamoDbQueryResultParser::new(entity_attribute_values);
                // TODO: Need to figure out how to set the version here. Pass it to deserialize?
                // TODO: Should it be the Entity or the EntityId?
                // I rather like it associated with the EntityId, so all of the other attributes
                // defined are part of the Entity itself, but not sure if that's going to work.
                Some(EntityAndId::deserialize(&result_parser)?)
            }
            None => None,
        })
    }

    async fn get_item_attributes<I, E>(
        &self,
        id: &I,
    ) -> Result<Option<EntityAttributeValues>, GetEntityError>
    where
        I: EntityId<E>,
        E: Entity<I>,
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

    pub async fn batch_get<I, E>(
        &self,
        ids: &HashSet<I>,
    ) -> Result<Vec<EntityAndId<I, E>>, GetEntityError>
    where
        I: EntityId<E>,
        E: Entity<I>,
    {
        // TODO: Use an actual DynamoDb batch get instead of multiple, individual gets.
        let requests = ids.into_iter().map(|id| self.get(id)).collect::<Vec<_>>();
        Ok(try_join_all(requests)
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>())
    }

    // TODO: Stream the results instead of returning them all?
    /// List E records which match the provided query, Q.
    pub async fn list<I, E, Q>(&self, request: ListEntitiesRequest<I, E, Q>) -> Result<ListEntitiesResponse<I, E, Q>, ListEntitiesError>
    where
        I: EntityId<E> + Clone,
        E: Entity<I>,
        Q: EntityQuery<E>,
    {
        let original_request = request.clone();
        let (pk_col, pk_val) = request.query.primary_key().into();
        let (sk_col, sk_val) = request.query.search_key().into();
        let key_condition_expression = format!("{} = :pk AND begins_with({}, :sk)", pk_col, sk_col);
        log::debug!("PK col: {:?}", pk_col);
        log::debug!("PK val: {:?}", pk_val);
        log::debug!("SK col: {:?}", sk_col);
        log::debug!("SK val: {:?}", sk_val);
        log::debug!("Key condition expression: {}", key_condition_expression);
        let last_entity_id =
            request.last_entity_id.map(Self::entity_id_attribute_values);
        let mut ddb_request = self
            .ddb
            .query()
            .table_name(self.table_name.clone())
            .key_condition_expression(key_condition_expression)
            .expression_attribute_values(":pk", pk_val)
            .expression_attribute_values(":sk", sk_val)
            .set_exclusive_start_key(last_entity_id);

        if let Some(index_name) = request.query.index_name() {
            ddb_request = ddb_request.index_name(index_name);
            log::debug!("Index name: {}", index_name);
        }

        if let Some(filter) = request.query.filter() {
            log::debug!("Filter expression: {:?}", filter.expression);
            ddb_request = ddb_request.filter_expression(filter.expression);
            for attribute_value in filter.attribute_values {
                log::debug!(
                    "Filter attribute: {:?}, and value: {:?}",
                    attribute_value.0,
                    attribute_value.1
                );
                ddb_request = ddb_request.expression_attribute_values(attribute_value.0, attribute_value.1);
            }
        }

        match ddb_request.send().await {
            Ok(result) => {
                if result.count == 0 {
                    Ok(ListEntitiesResponse::new(vec![], None, original_request))
                } else {
                    // let last_evaluated_key = result.last_evaluated_key;
                    let items = result.items.unwrap();
                    log::debug!("Found items: {:?}", items);
                    let last_entity_id =
                        result.last_evaluated_key
                            .map(|last_key| {
                                let parser = DynamoDbQueryResultParser::new(last_key);
                                I::deserialize(&parser).unwrap()
                            });

                    let entities = items
                        .into_iter()
                        .map(DynamoDbQueryResultParser::new)
                        // TODO: Need to do something better than pass the version as an argument to deserialize?
                        .map(|parser| EntityAndId::deserialize(&parser))
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(ListEntitiesResponse::new(entities, last_entity_id, original_request))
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

    fn entity_id_attribute_values<I, E>(id: I) -> EntityAttributeValues
    where
        I: EntityId<E>,
        E: Entity<I>,
    {
        let mut attribute_values = EntityAttributeValues::new();
        let (pk_col, pk_val) = id.primary_key().into();
        let (sk_col, sk_val) = id.search_key().into();
        log::debug!("Exclusive entity PK col: {:?}", pk_col);
        log::debug!("Exclusive entity PK val: {:?}", pk_val);
        log::debug!("Exclusive entity SK col: {:?}", sk_col);
        log::debug!("Exclusive entity SK val: {:?}", sk_val);
        attribute_values.insert(pk_col, pk_val);
        attribute_values.insert(sk_col, sk_val);
        attribute_values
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
        I: EntityId<E>,
        E: Entity<I>,
    {
        log::debug!("Update id {:?} with record {:?}", id, entity);
        let (pk_col, pk_val) = id.primary_key().into();
        let (sk_col, sk_val) = id.search_key().into();
        log::debug!("PK: col: {:?}, val: {:?}", pk_col, pk_val);
        log::debug!("SK: col: {:?}, val: {:?}", sk_col, sk_val);

        let serialized = E::serialize(&entity);
        // TODO: If auditable, capture diff between existing and new.
        // The attribute_not_exists part is for backward compatibility, when the entity's version
        // has not yet been stored (i.e. was created before versioning existed). If we delete all
        // data and start from scratch, or entity versions are written for all entities in the DB,
        // then that part can be removed.
        let condition_expression = format!(
            "attribute_exists({}) AND attribute_exists({}) AND (entity_version = :original_entity_version OR attribute_not_exists({}))",
            pk_col, sk_col,
            ENTITY_VERSION_KEY,
        );
        let update_expression = serialized
            .iter()
            .map(|(key, _)| format!("#{} = :{}", key, key))
            .join(", ");

        // Use expression attribute names to avoid conflicts with DynamoDB reserved words.
        // https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.ExpressionAttributeNames.html
        // https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ReservedWords.html
        let update_expression_attribute_names = serialized
            .iter()
            .map(|(key, _)| (format!("#{}", key), key.clone()))
            .collect::<HashMap<_, _>>();
        let mut update_expression_attribute_values = serialized
            .into_iter()
            .map(|(key, value)| (format!(":{}", key), value))
            .collect::<HashMap<_, _>>();
        update_expression_attribute_values.insert(
            ":original_entity_version".to_string(),
            AttributeValue::N(entity.version().to_string()),
        );
        log::debug!("Condition expression: {}", condition_expression);
        log::debug!("Update expression: {}", update_expression);
        log::debug!(
            "Update expression attribute values: {:?}",
            update_expression_attribute_values
        );
        let update_item = Update::builder()
            .table_name(self.table_name.clone())
            .key(pk_col.clone(), pk_val)
            .key(sk_col.clone(), sk_val)
            .update_expression(format!("SET {}", update_expression))
            .set_expression_attribute_names(Some(update_expression_attribute_names))
            .set_expression_attribute_values(Some(update_expression_attribute_values))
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
        E: Entity<I>,
        I: EntityId<E>,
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
            return if let TransactWriteItemsError::TransactionCanceledException(_) = &service_err {
                Err(DeleteEntityError::NoSuchEntity)
            } else {
                Err(DeleteEntityError::DeleteFailure(service_err).into())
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
