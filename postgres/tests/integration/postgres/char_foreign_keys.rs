//! Foreign keys from a char(n) column to a text or varchar column.
//!
//! PostgreSQL compares such a child key with the parent key after it casts the
//! child key to text, and the cast removes the spaces at the end. tursopg
//! stores a char(n) value with these spaces, so each check of the key and each
//! referential action casts the child key first. The char(3) child key 'ab'
//! then matches the parent key 'ab', and it does not match the parent key
//! 'ab '.
//!
//! A PostgreSQL session of tursopg does not check foreign keys yet. That is
//! gap D-01 in `conformance/pg-sqltests/gaps/errors.sqltest`. Each test here
//! turns the checks on with `connect_with_foreign_keys`.
//!
//! Each test has three parts. `GIVEN` is the state before the statement under
//! test, `WHEN` is that statement, and `THEN` is its result. Each test asserts
//! the PostgreSQL 18 result. When a write of a parent row fails, tursopg gives
//! the PostgreSQL SQLSTATE with the message of SQLite, so these tests assert
//! only the SQLSTATE of an error.

use super::cross_schema_foreign_keys::{connect_with_foreign_keys, rows};
use crate::common::TempDatabase;

#[turso_macros::test]
fn insert_of_a_char_key_whose_text_parent_exists_is_accepted(db: TempDatabase) {
    // GIVEN: a char(3) column that references the text key 'ab'.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (r char(3) REFERENCES p);
         INSERT INTO p VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the key 'ab' is inserted, which the column stores as 'ab '.
    conn.execute("INSERT INTO c VALUES ('ab')").unwrap();

    // THEN: the row is stored with the padded key.
    assert_eq!(
        rows(&conn, "SELECT r || '|', octet_length(r) FROM c"),
        "ab||3"
    );
}

#[turso_macros::test]
fn insert_of_a_char_key_whose_varchar_parent_exists_is_accepted(db: TempDatabase) {
    // GIVEN: a char(3) column that references the varchar(5) key 'ab'.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k varchar(5) PRIMARY KEY);
         CREATE TABLE c (r char(3) REFERENCES p);
         INSERT INTO p VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the key 'ab' is inserted.
    conn.execute("INSERT INTO c VALUES ('ab')").unwrap();

    // THEN: the row is stored.
    assert_eq!(rows(&conn, "SELECT count(*) FROM c"), "1");
}

#[turso_macros::test]
fn insert_of_a_char_key_into_a_composite_foreign_key_is_accepted(db: TempDatabase) {
    // GIVEN: an (int, char(3)) key that references an (int, text) key.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (a int, k text, PRIMARY KEY (a, k));
         CREATE TABLE c (a int, r char(3), FOREIGN KEY (a, r) REFERENCES p);
         INSERT INTO p VALUES (1, 'ab');",
    )
    .unwrap();

    // WHEN: the key (1, 'ab') is inserted.
    conn.execute("INSERT INTO c VALUES (1, 'ab')").unwrap();

    // THEN: the row is stored.
    assert_eq!(rows(&conn, "SELECT count(*) FROM c"), "1");
}

#[turso_macros::test]
fn insert_of_a_char_key_fails_when_the_text_parent_key_ends_with_a_space(db: TempDatabase) {
    // GIVEN: a char(3) column that references a text column with the key
    // 'ab ', which ends with a space.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (r char(3) REFERENCES p);
         INSERT INTO p VALUES ('ab ');",
    )
    .unwrap();

    // WHEN: the key 'ab' is inserted. Its cast to text is 'ab'.
    let error = conn.execute("INSERT INTO c VALUES ('ab')").unwrap_err();

    // THEN: no parent key is 'ab', so the insert fails and stores no row.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(rows(&conn, "SELECT count(*) FROM c"), "0");
}

#[turso_macros::test]
fn update_of_a_char_key_to_an_existing_text_parent_is_accepted(db: TempDatabase) {
    // GIVEN: the text keys 'ab' and 'cd', and a child row without a key.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (id int, r char(3) REFERENCES p);
         INSERT INTO p VALUES ('ab'), ('cd');
         INSERT INTO c VALUES (1, NULL);",
    )
    .unwrap();

    // WHEN: the child row gets the key 'cd'.
    conn.execute("UPDATE c SET r = 'cd'").unwrap();

    // THEN: the row has the key.
    assert_eq!(rows(&conn, "SELECT r || '|' FROM c"), "cd|");
}

#[turso_macros::test]
fn delete_of_a_text_parent_of_a_char_key_fails(db: TempDatabase) {
    // GIVEN: the char(3) child key 'ab' of the text key 'ab'.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (r char(3) REFERENCES p);
         INSERT INTO p VALUES ('ab');
         INSERT INTO c VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the parent row is deleted.
    let error = conn.execute("DELETE FROM p").unwrap_err();

    // THEN: the delete fails and the parent row stays.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(rows(&conn, "SELECT k FROM p"), "ab");
}

#[turso_macros::test]
fn delete_of_a_text_parent_of_an_indexed_char_key_fails(db: TempDatabase) {
    // GIVEN: the char(3) child key 'ab' of the text key 'ab', and an index on
    // the child key. The index orders the keys as char(3) values, so the
    // check of the delete must not use it.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (r char(3) REFERENCES p);
         CREATE INDEX c_r ON c (r);
         INSERT INTO p VALUES ('ab');
         INSERT INTO c VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the parent row is deleted.
    let error = conn.execute("DELETE FROM p").unwrap_err();

    // THEN: the delete fails and the parent row stays.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(rows(&conn, "SELECT k FROM p"), "ab");
}

#[turso_macros::test]
fn update_of_a_text_parent_key_of_a_char_key_fails(db: TempDatabase) {
    // GIVEN: the char(3) child key 'ab' of the text key 'ab'.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (r char(3) REFERENCES p);
         INSERT INTO p VALUES ('ab');
         INSERT INTO c VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the parent key changes to 'cd'.
    let error = conn.execute("UPDATE p SET k = 'cd'").unwrap_err();

    // THEN: the update fails and the parent key stays.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(rows(&conn, "SELECT k FROM p"), "ab");
}

#[turso_macros::test]
fn delete_of_a_text_key_that_ends_with_a_space_ignores_the_char_children_of_another_key(
    db: TempDatabase,
) {
    // GIVEN: the text keys 'ab' and 'ab ', and the char(3) child key 'ab',
    // which is the child of 'ab'.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (r char(3) REFERENCES p);
         INSERT INTO p VALUES ('ab'), ('ab ');
         INSERT INTO c VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the parent key 'ab ' is deleted.
    conn.execute("DELETE FROM p WHERE k = 'ab '").unwrap();

    // THEN: no child row references 'ab ', so the delete is accepted.
    assert_eq!(rows(&conn, "SELECT k || '|' FROM p"), "ab|");
}

#[turso_macros::test]
fn on_delete_cascade_keeps_the_char_children_of_another_text_key(db: TempDatabase) {
    // GIVEN: the text keys 'ab' and 'ab ', and the char(3) child key 'ab' of
    // 'ab', with ON DELETE CASCADE.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (r char(3) REFERENCES p ON DELETE CASCADE);
         INSERT INTO p VALUES ('ab'), ('ab ');
         INSERT INTO c VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the parent key 'ab ' is deleted, and then the parent key 'ab'.
    conn.execute("DELETE FROM p WHERE k = 'ab '").unwrap();
    let after_first_delete = rows(&conn, "SELECT count(*) FROM c");
    conn.execute("DELETE FROM p WHERE k = 'ab'").unwrap();

    // THEN: the first delete keeps the child row, and the second deletes it.
    assert_eq!(after_first_delete, "1");
    assert_eq!(rows(&conn, "SELECT count(*) FROM c"), "0");
}

#[turso_macros::test]
fn on_delete_set_null_keeps_the_char_children_of_another_text_key(db: TempDatabase) {
    // GIVEN: the text keys 'ab' and 'ab ', and the char(3) child key 'ab' of
    // 'ab', with ON DELETE SET NULL.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (r char(3) REFERENCES p ON DELETE SET NULL);
         INSERT INTO p VALUES ('ab'), ('ab ');
         INSERT INTO c VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the parent key 'ab ' is deleted.
    conn.execute("DELETE FROM p WHERE k = 'ab '").unwrap();

    // THEN: the child row keeps its key.
    assert_eq!(rows(&conn, "SELECT r || '|' FROM c"), "ab|");
}

#[turso_macros::test]
fn on_update_cascade_gives_the_char_children_the_new_text_key(db: TempDatabase) {
    // GIVEN: the char(3) child key 'ab' of the text key 'ab', with ON UPDATE
    // CASCADE.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (r char(3) REFERENCES p ON UPDATE CASCADE);
         INSERT INTO p VALUES ('ab');
         INSERT INTO c VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the parent key changes to 'cd'.
    conn.execute("UPDATE p SET k = 'cd'").unwrap();

    // THEN: the child key is 'cd', padded to 3 characters.
    assert_eq!(
        rows(&conn, "SELECT r || '|', octet_length(r) FROM c"),
        "cd||3"
    );
}

#[turso_macros::test]
fn insert_of_a_row_whose_char_key_references_its_own_text_key_is_accepted(db: TempDatabase) {
    // GIVEN: a table whose char(3) column references its own text key.
    let conn = connect_with_foreign_keys(&db);
    conn.execute("CREATE TABLE t (k text PRIMARY KEY, r char(3) REFERENCES t)")
        .unwrap();

    // WHEN: a row whose child key is its own key is inserted.
    conn.execute("INSERT INTO t VALUES ('ab', 'ab')").unwrap();

    // THEN: the row is stored.
    assert_eq!(rows(&conn, "SELECT k, r || '|' FROM t"), "ab|ab|");
}

#[turso_macros::test]
fn update_of_a_row_whose_char_key_references_its_own_text_key_is_accepted(db: TempDatabase) {
    // GIVEN: a table whose char(3) column references its own text key, with
    // the row ('ab', NULL).
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE t (k text PRIMARY KEY, r char(3) REFERENCES t);
         INSERT INTO t VALUES ('ab', NULL);",
    )
    .unwrap();

    // WHEN: the row gets the key 'cd' and the child key 'cd' at once.
    conn.execute("UPDATE t SET k = 'cd', r = 'cd'").unwrap();

    // THEN: the row has both keys.
    assert_eq!(rows(&conn, "SELECT k, r || '|' FROM t"), "cd|cd|");
}
