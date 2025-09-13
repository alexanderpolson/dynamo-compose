# Overview
This crate is a layer on top of the AWS DynamoDb SDK that makes it easier to deal with entity storage and retrieval.

# Features
* Supports general CRUD operations
* Automatic entity versioning, which ensures consistency of writes.
* Optional change log for each entity.
* Use of transactions for versioning and change logs
* Pagination of results.

## Planned
* Batch gets.
* Macros to make it easier and more concise to define entities.

# Testing
Runs both unit and integration tests
* `localstack start` (in a separate terminal)
* `AWS_PROFILE=localstack cargo test`

## To Do
* [Mocks](https://docs.rs/mockall/latest/mockall/#getting-started)
  * [Example](https://docs.aws.amazon.com/sdk-for-rust/latest/dg/testing.html)
* [Code Coverage](https://doc.rust-lang.org/rustc/instrument-coverage.html)
* [Use a specific toolchain](https://rust-lang.github.io/rustup/overrides.html#the-toolchain-file)