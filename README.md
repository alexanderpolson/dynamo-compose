# Overview

This doc describes how entity versioning for everyting will work, as well as change log tracking on top of that.

## Versioning

Will always be used to ensure consistency.

* [How to blog post](https://aws.amazon.com/blogs/database/implementing-version-control-using-amazon-dynamodb/)
  The sk will be an incrementing version number
* Top level record stores the current version's data and the current version number.

* On creation, validate that the entity_version AttributeValue doesn't exist (fail if it does).

* Get the current record.
* Add entity_version + 1 to the record to update, or set entity_version to 1 if the column doesn't yet exist.
* Add condition that either the entity_version field doesn't exist, or if it does that it's value is the original's
  entity version.

# Auditing

* If the entity's track_changes attribute is true, then continue.
* Execute versioning logic (see above)
* Get the difference between the current and new records. This includes the entity_version attribute, which acts as the
  sk for the change log.
    * If the "updated_at" AttributeValue doesn't exist, at it with the current OffsetDateTime to the change log.
* Calculate the change log's key: "change_log:ENTITY_SK,ENTITY_PK".
* Add the difference, along with the calculated key, to a new Put struct.
* Apply the additional Put struct to the TransactWrite struct.