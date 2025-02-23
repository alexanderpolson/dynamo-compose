# Overview
This crate is a layer on top of the AWS DynamoDb SDK that makes it easier to deal with entity storage and retrieval.

# Testing
* Unit tests
  * `cargo test`
* Integration Tests
  * `localstack start` (in a separate terminal)
  * `cd integration-tests`
  * `cargo test`

# Features
* Supports general CRUD operations
* Automatic entity versioning, which ensures consistency of writes.
* Optional change log for each entity.
* Use of transactions for versioning and change logs

## Planned
* Pagination of results.
* Batch gets.
* Macros to make it easier and more concise to define entities.


