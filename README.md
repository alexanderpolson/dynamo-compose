# Overview
This crate is a layer on top of the AWS DynamoDb SDK that makes it easier to deal with entity storage and retrieval.

# Features
* Supports general CRUD operations
* Automatic entity versioning, which ensures consistency of writes.
* Optional change log for each entity.
* Use of transactions for versioning and change logs

## Planned
* Pagination of results.
* Batch gets.
* Macros to make it easier and more concise to define entities.

# Testing
Runs both unit and integration tests
* `localstack start` (in a separate terminal)
* `AWS_PROFILE=localstack cargo test`
