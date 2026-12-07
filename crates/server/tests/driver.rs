//! Compatibility tests using the official MongoDB Rust driver against an in-process server.

use std::sync::Arc;

use futures_util::TryStreamExt;
use localmongo_engine::Engine;
use localmongo_server::{Server, ServerConfig, ServerHandle};
use mongodb::bson::{Bson, Document, doc, oid::ObjectId};
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::options::{IndexOptions, ReturnDocument};
use mongodb::{Client, Collection, IndexModel};
use serde::{Deserialize, Serialize};

async fn start_with(engine: Engine) -> (ServerHandle, Client) {
    let handle = Server::start(Arc::new(engine), ServerConfig::default()).await.unwrap();
    let client = Client::with_uri_str(format!("{}?serverSelectionTimeoutMS=3000", handle.uri())).await.unwrap();
    (handle, client)
}

async fn start() -> (ServerHandle, Client) {
    start_with(Engine::in_memory()).await
}

fn write_error_code(err: &mongodb::error::Error) -> Option<i32> {
    match &*err.kind {
        ErrorKind::Write(WriteFailure::WriteError(e)) => Some(e.code),
        ErrorKind::InsertMany(e) => e.write_errors.as_ref().and_then(|w| w.first()).map(|w| w.code),
        ErrorKind::Command(e) => Some(e.code),
        _ => None,
    }
}

#[tokio::test]
async fn handshake_and_ping() {
    let (_h, client) = start().await;
    let r = client.database("admin").run_command(doc! { "ping": 1 }).await.unwrap();
    assert_eq!(r.get_f64("ok").unwrap(), 1.0);
    let info = client.database("admin").run_command(doc! { "buildInfo": 1 }).await.unwrap();
    assert_eq!(info.get_str("version").unwrap(), "7.0.0");
    assert!(client.list_database_names().await.unwrap().is_empty());
}

#[tokio::test]
async fn crud_round_trip() {
    let (_h, client) = start().await;
    let users: Collection<Document> = client.database("app").collection("users");

    let r = users.insert_one(doc! { "name": "Ana", "age": 31, "tags": ["admin", "dev"] }).await.unwrap();
    assert!(matches!(r.inserted_id, Bson::ObjectId(_)));
    users
        .insert_many(vec![
            doc! { "name": "Bo", "age": 25, "tags": ["dev"] },
            doc! { "name": "Cy", "age": 40, "tags": [] },
        ])
        .await
        .unwrap();

    let names: Vec<String> = users
        .find(doc! { "tags": "dev" })
        .sort(doc! { "age": -1 })
        .projection(doc! { "_id": 0, "name": 1 })
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.get_str("name").unwrap().to_string())
        .collect();
    assert_eq!(names, vec!["Ana", "Bo"]);

    let r = users
        .update_one(doc! { "name": "Bo" }, doc! { "$inc": { "age": 1 }, "$push": { "tags": "ops" } })
        .await
        .unwrap();
    assert_eq!((r.matched_count, r.modified_count), (1, 1));
    let bo = users.find_one(doc! { "name": "Bo" }).await.unwrap().unwrap();
    assert_eq!(bo.get_i32("age").unwrap(), 26);
    assert_eq!(bo.get_array("tags").unwrap().len(), 2);

    let r = users.update_many(doc! { "age": { "$gte": 30 } }, doc! { "$set": { "senior": true } }).await.unwrap();
    assert_eq!(r.modified_count, 2);

    let r = users.replace_one(doc! { "name": "Cy" }, doc! { "name": "Cy", "age": 41 }).await.unwrap();
    assert_eq!(r.modified_count, 1);
    let cy = users.find_one(doc! { "name": "Cy" }).await.unwrap().unwrap();
    assert!(cy.get("senior").is_none());

    let r = users.delete_one(doc! { "name": "Ana" }).await.unwrap();
    assert_eq!(r.deleted_count, 1);
    let r = users.delete_many(doc! {}).await.unwrap();
    assert_eq!(r.deleted_count, 2);
    assert_eq!(users.count_documents(doc! {}).await.unwrap(), 0);
}

#[tokio::test]
async fn cursors_page_through_get_more() {
    let (_h, client) = start().await;
    let c: Collection<Document> = client.database("app").collection("items");
    let docs: Vec<Document> = (0..250).map(|i| doc! { "i": i }).collect();
    c.insert_many(docs).await.unwrap();

    let all: Vec<Document> = c.find(doc! {}).batch_size(7).await.unwrap().try_collect().await.unwrap();
    assert_eq!(all.len(), 250);
    assert_eq!(all[249].get_i32("i").unwrap(), 249);

    let page: Vec<Document> = c
        .find(doc! { "i": { "$gte": 100 } })
        .sort(doc! { "i": 1 })
        .skip(10)
        .limit(5)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let is: Vec<i32> = page.iter().map(|d| d.get_i32("i").unwrap()).collect();
    assert_eq!(is, vec![110, 111, 112, 113, 114]);

    let agg: Vec<Document> =
        c.aggregate(vec![doc! { "$match": {} }]).batch_size(3).await.unwrap().try_collect().await.unwrap();
    assert_eq!(agg.len(), 250);
}

#[tokio::test]
async fn unique_index_reports_duplicate_key() {
    let (_h, client) = start().await;
    let c: Collection<Document> = client.database("app").collection("accounts");
    let model =
        IndexModel::builder().keys(doc! { "email": 1 }).options(IndexOptions::builder().unique(true).build()).build();
    let name = c.create_index(model).await.unwrap().index_name;
    assert_eq!(name, "email_1");

    c.insert_one(doc! { "email": "a@x.io" }).await.unwrap();
    let err = c.insert_one(doc! { "email": "a@x.io" }).await.unwrap_err();
    assert_eq!(write_error_code(&err), Some(11000), "{err:?}");

    let err = c.insert_many(vec![doc! { "email": "b@x.io" }, doc! { "email": "b@x.io" }]).await.unwrap_err();
    assert_eq!(write_error_code(&err), Some(11000));
    assert_eq!(c.count_documents(doc! {}).await.unwrap(), 2);

    let names = c.list_index_names().await.unwrap();
    assert_eq!(names, vec!["_id_", "email_1"]);
    c.drop_index("email_1").await.unwrap();
    assert_eq!(c.list_index_names().await.unwrap(), vec!["_id_"]);
}

#[tokio::test]
async fn upserts_and_find_one_and_update() {
    let (_h, client) = start().await;
    let c: Collection<Document> = client.database("app").collection("counters");

    let r = c.update_one(doc! { "_id": "orders" }, doc! { "$inc": { "seq": 1 } }).upsert(true).await.unwrap();
    assert_eq!(r.upserted_id, Some(Bson::String("orders".into())));

    let next = c
        .find_one_and_update(doc! { "_id": "orders" }, doc! { "$inc": { "seq": 1 } })
        .return_document(ReturnDocument::After)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.get_i32("seq").unwrap(), 2);

    let created = c
        .find_one_and_update(doc! { "_id": "invoices" }, doc! { "$setOnInsert": { "seq": 100 } })
        .upsert(true)
        .return_document(ReturnDocument::After)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(created.get_i32("seq").unwrap(), 100);

    let removed = c.find_one_and_delete(doc! { "_id": "orders" }).await.unwrap().unwrap();
    assert_eq!(removed.get_i32("seq").unwrap(), 2);
    assert_eq!(c.estimated_document_count().await.unwrap(), 1);
}

#[tokio::test]
async fn counts_distinct_and_aggregation() {
    let (_h, client) = start().await;
    let c: Collection<Document> = client.database("shop").collection("orders");
    c.insert_many(vec![
        doc! { "customer": "ana", "total": 30, "items": ["a", "b"] },
        doc! { "customer": "bo", "total": 10, "items": ["b"] },
        doc! { "customer": "ana", "total": 5, "items": ["c"] },
    ])
    .await
    .unwrap();

    assert_eq!(c.count_documents(doc! { "customer": "ana" }).await.unwrap(), 2);
    let customers = c.distinct("customer", doc! {}).await.unwrap();
    assert_eq!(customers, vec![Bson::String("ana".into()), Bson::String("bo".into())]);

    let totals: Vec<Document> = c
        .aggregate(vec![
            doc! { "$group": { "_id": "$customer", "sum": { "$sum": "$total" }, "n": { "$sum": 1 } } },
            doc! { "$sort": { "sum": -1 } },
        ])
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(totals[0], doc! { "_id": "ana", "sum": 35, "n": 2 });
    assert_eq!(totals[1], doc! { "_id": "bo", "sum": 10, "n": 1 });

    let items: Vec<Document> = c
        .aggregate(vec![doc! { "$unwind": "$items" }, doc! { "$sortByCount": "$items" }, doc! { "$limit": 1 }])
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(items[0], doc! { "_id": "b", "count": 2 });
}

#[tokio::test]
async fn catalog_operations() {
    let (_h, client) = start().await;
    let db = client.database("cat");
    db.create_collection("a").await.unwrap();
    let err = db.create_collection("a").await.unwrap_err();
    assert_eq!(write_error_code(&err), Some(48));
    db.collection::<Document>("b").insert_one(doc! { "x": 1 }).await.unwrap();

    let mut names = db.list_collection_names().await.unwrap();
    names.sort();
    assert_eq!(names, vec!["a", "b"]);
    assert_eq!(client.list_database_names().await.unwrap(), vec!["cat"]);

    client.database("admin").run_command(doc! { "renameCollection": "cat.b", "to": "cat.c" }).await.unwrap();
    let c = db.collection::<Document>("c");
    assert_eq!(c.count_documents(doc! {}).await.unwrap(), 1);

    db.collection::<Document>("a").drop().await.unwrap();
    db.collection::<Document>("missing").drop().await.unwrap();
    db.drop().await.unwrap();
    assert!(client.list_database_names().await.unwrap().is_empty());
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Product {
    #[serde(rename = "_id")]
    id: ObjectId,
    name: String,
    price: f64,
    stock: i32,
}

#[tokio::test]
async fn typed_collections_round_trip() {
    let (_h, client) = start().await;
    let products: Collection<Product> = client.database("shop").collection("products");
    let p = Product { id: ObjectId::new(), name: "Lamp".into(), price: 19.99, stock: 3 };
    products.insert_one(&p).await.unwrap();
    let got = products.find_one(doc! { "_id": p.id }).await.unwrap().unwrap();
    assert_eq!(got, p);
}

#[tokio::test]
async fn errors_match_mongodb_codes() {
    let (_h, client) = start().await;
    let db = client.database("app");
    let err = db.run_command(doc! { "noSuchCommand": 1 }).await.unwrap_err();
    assert_eq!(write_error_code(&err), Some(59));
    let c: Collection<Document> = db.collection("x");
    c.insert_one(doc! { "_id": 1, "s": "text" }).await.unwrap();
    let err = c.update_one(doc! { "_id": 1 }, doc! { "$inc": { "s": 1 } }).await.unwrap_err();
    assert_eq!(write_error_code(&err), Some(14));
    let err = c.update_one(doc! { "_id": 1 }, doc! { "$set": { "_id": 2 } }).await.unwrap_err();
    assert_eq!(write_error_code(&err), Some(66));
    let err = c.find(doc! { "a": { "$bogus": 1 } }).await.unwrap_err();
    assert_eq!(write_error_code(&err), Some(2));
}

#[tokio::test]
async fn data_survives_restart_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.redb");
    {
        let (h, client) = start_with(Engine::open_file(&path).unwrap()).await;
        let c: Collection<Document> = client.database("app").collection("notes");
        c.insert_many(vec![doc! { "_id": 1, "t": "first" }, doc! { "_id": 2, "t": "second" }]).await.unwrap();
        c.create_index(IndexModel::builder().keys(doc! { "t": 1 }).build()).await.unwrap();
        c.delete_one(doc! { "_id": 1 }).await.unwrap();
        client.shutdown().await;
        h.shutdown();
        h.wait().await;
    }
    let (_h, client) = start_with(Engine::open_file(&path).unwrap()).await;
    let c: Collection<Document> = client.database("app").collection("notes");
    let docs: Vec<Document> = c.find(doc! {}).await.unwrap().try_collect().await.unwrap();
    assert_eq!(docs, vec![doc! { "_id": 2, "t": "second" }]);
    assert_eq!(c.list_index_names().await.unwrap(), vec!["_id_", "t_1"]);
}

#[tokio::test]
async fn shutdown_command_stops_server() {
    let (h, client) = start().await;
    let _ = client.database("admin").run_command(doc! { "shutdown": 1 }).await;
    tokio::time::timeout(std::time::Duration::from_secs(5), h.wait()).await.expect("server should stop");
}

// ---------------------------------------------------------------------------------------------
// Users and SCRAM authentication (never enforced: anonymous connections keep working)
// ---------------------------------------------------------------------------------------------

async fn client_with(handle: &ServerHandle, credentials: &str, options: &str) -> mongodb::error::Result<Client> {
    let uri = handle.uri().replace("mongodb://", &format!("mongodb://{credentials}@"));
    let client = Client::with_uri_str(format!("{uri}?serverSelectionTimeoutMS=3000{options}")).await?;
    client.database("app").run_command(doc! { "ping": 1 }).await?;
    Ok(client)
}

#[tokio::test]
async fn scram_login_with_both_mechanisms() {
    let (h, anonymous) = start().await;
    anonymous.database("admin").run_command(doc! { "createUser": "dev", "pwd": "s3cret", "roles": [] }).await.unwrap();

    // The driver negotiates the mechanism (SCRAM-SHA-256) and also verifies the server signature.
    let c = client_with(&h, "dev:s3cret", "").await.unwrap();
    let status = c.database("admin").run_command(doc! { "connectionStatus": 1 }).await.unwrap();
    let users = status.get_document("authInfo").unwrap().get_array("authenticatedUsers").unwrap();
    assert_eq!(users.len(), 1);

    client_with(&h, "dev:s3cret", "&authMechanism=SCRAM-SHA-1").await.unwrap();
    client_with(&h, "dev:s3cret", "&authMechanism=SCRAM-SHA-256").await.unwrap();
    // authSource may be any database: a user created in admin still logs in (a local convenience).
    client_with(&h, "dev:s3cret", "&authSource=mydb").await.unwrap();
    // Special characters in the password, percent-encoded in the URI.
    anonymous
        .database("admin")
        .run_command(doc! { "createUser": "odd", "pwd": "p@ss:w/rd,=", "roles": [] })
        .await
        .unwrap();
    client_with(&h, "odd:p%40ss%3Aw%2Frd%2C%3D", "").await.unwrap();
}

#[tokio::test]
async fn scram_rejects_wrong_credentials_but_anonymous_still_works() {
    let (h, anonymous) = start().await;
    anonymous
        .database("admin")
        .run_command(doc! { "createUser": "dev", "pwd": "right", "roles": ["readWrite"] })
        .await
        .unwrap();
    for creds in ["dev:wrong", "nobody:right"] {
        let err = client_with(&h, creds, "").await.unwrap_err();
        assert!(err.to_string().contains("Authentication failed"), "{creds}: {err}");
    }
    // Authentication is never required.
    let coll: Collection<Document> = anonymous.database("app").collection("t");
    coll.insert_one(doc! { "x": 1 }).await.unwrap();
}

#[tokio::test]
async fn user_management_commands() {
    let (h, c) = start().await;
    let admin = c.database("admin");
    admin
        .run_command(
            doc! { "createUser": "ana", "pwd": "one", "roles": ["readWrite", { "role": "read", "db": "other" }] },
        )
        .await
        .unwrap();
    let dup = admin.run_command(doc! { "createUser": "ana", "pwd": "x", "roles": [] }).await.unwrap_err();
    assert_eq!(write_error_code(&dup), Some(51003));

    let info = admin.run_command(doc! { "usersInfo": "ana" }).await.unwrap();
    let u = info.get_array("users").unwrap()[0].as_document().unwrap();
    assert_eq!(u.get_str("user").unwrap(), "ana");
    assert_eq!(u.get_array("roles").unwrap().len(), 2);
    assert!(u.get_document("credentials").is_err(), "credentials stay hidden by default");

    admin.run_command(doc! { "updateUser": "ana", "pwd": "two" }).await.unwrap();
    client_with(&h, "ana:two", "").await.unwrap();
    assert!(client_with(&h, "ana:one", "").await.is_err());

    admin.run_command(doc! { "dropUser": "ana" }).await.unwrap();
    assert!(client_with(&h, "ana:two", "").await.is_err());
    let gone = admin.run_command(doc! { "dropUser": "ana" }).await.unwrap_err();
    assert_eq!(write_error_code(&gone), Some(11));
}

#[tokio::test]
async fn users_survive_a_restart_of_a_persistent_instance() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.redb");
    {
        let storage = localmongo_engine::storage::RedbStorage::open(&path).unwrap();
        let engine = Engine::with_storage(Box::new(storage)).unwrap();
        localmongo_server::auth::upsert_user(&engine, "admin", "dev", "pw1").unwrap();
        localmongo_server::auth::upsert_user(&engine, "admin", "dev", "pw2").unwrap(); // changes the password
    }
    let storage = localmongo_engine::storage::RedbStorage::open(&path).unwrap();
    let (h, _c) = start_with(Engine::with_storage(Box::new(storage)).unwrap()).await;
    client_with(&h, "dev:pw2", "").await.unwrap();
    assert!(client_with(&h, "dev:pw1", "").await.is_err());
}

// ---------------------------------------------------------------------------------------------
// Multi-document transactions
// ---------------------------------------------------------------------------------------------

fn has_label(err: &mongodb::error::Error, label: &str) -> bool {
    err.contains_label(label)
}

async fn count(c: &Collection<Document>) -> u64 {
    c.count_documents(doc! {}).await.unwrap()
}

#[tokio::test]
async fn transaction_commit_is_atomic_and_isolated() {
    let (_h, client) = start().await;
    let a: Collection<Document> = client.database("shop").collection("accounts");
    let log: Collection<Document> = client.database("shop").collection("log");
    a.insert_many(vec![doc! { "_id": "ana", "bal": 100 }, doc! { "_id": "bo", "bal": 0 }]).await.unwrap();

    let mut s = client.start_session().await.unwrap();
    s.start_transaction().await.unwrap();
    a.update_one(doc! { "_id": "ana" }, doc! { "$inc": { "bal": -30 } }).session(&mut s).await.unwrap();
    a.update_one(doc! { "_id": "bo" }, doc! { "$inc": { "bal": 30 } }).session(&mut s).await.unwrap();
    log.insert_one(doc! { "what": "transfer" }).session(&mut s).await.unwrap();

    // Read your own writes inside the transaction...
    let own = a.find_one(doc! { "_id": "bo" }).session(&mut s).await.unwrap().unwrap();
    assert_eq!(own.get_i32("bal").unwrap(), 30);
    assert_eq!(log.count_documents(doc! {}).session(&mut s).await.unwrap(), 1);
    // ...while everybody else still sees the old state.
    assert_eq!(a.find_one(doc! { "_id": "bo" }).await.unwrap().unwrap().get_i32("bal").unwrap(), 0);
    assert_eq!(count(&log).await, 0);

    s.commit_transaction().await.unwrap();
    assert_eq!(a.find_one(doc! { "_id": "ana" }).await.unwrap().unwrap().get_i32("bal").unwrap(), 70);
    assert_eq!(a.find_one(doc! { "_id": "bo" }).await.unwrap().unwrap().get_i32("bal").unwrap(), 30);
    assert_eq!(count(&log).await, 1);
}

#[tokio::test]
async fn transaction_abort_discards_everything() {
    let (_h, client) = start().await;
    let c: Collection<Document> = client.database("t").collection("c");
    c.insert_one(doc! { "_id": 1, "v": "old" }).await.unwrap();
    let mut s = client.start_session().await.unwrap();
    s.start_transaction().await.unwrap();
    c.update_one(doc! { "_id": 1 }, doc! { "$set": { "v": "new" } }).session(&mut s).await.unwrap();
    c.insert_one(doc! { "_id": 2 }).session(&mut s).await.unwrap();
    c.delete_one(doc! { "_id": 1 }).session(&mut s).await.unwrap();
    s.abort_transaction().await.unwrap();
    assert_eq!(count(&c).await, 1);
    assert_eq!(c.find_one(doc! { "_id": 1 }).await.unwrap().unwrap().get_str("v").unwrap(), "old");
}

#[tokio::test]
async fn transaction_write_conflict_first_committer_wins() {
    let (_h, client) = start().await;
    let c: Collection<Document> = client.database("t").collection("c");
    c.insert_one(doc! { "_id": 1, "n": 0 }).await.unwrap();
    let (mut s1, mut s2) = (client.start_session().await.unwrap(), client.start_session().await.unwrap());
    s1.start_transaction().await.unwrap();
    s2.start_transaction().await.unwrap();
    c.update_one(doc! { "_id": 1 }, doc! { "$inc": { "n": 1 } }).session(&mut s1).await.unwrap();
    // Both transactions changed the same document; the first one to commit wins.
    c.update_one(doc! { "_id": 1 }, doc! { "$inc": { "n": 10 } }).session(&mut s2).await.unwrap();
    s1.commit_transaction().await.unwrap();
    // The loser finds out at its next command (or at commit), with the retryable label.
    let err = c.update_one(doc! { "_id": 1 }, doc! { "$inc": { "n": 100 } }).session(&mut s2).await.unwrap_err();
    assert!(has_label(&err, "TransientTransactionError"), "{err}");
    assert_eq!(write_error_code(&err), Some(112));
    let err = s2.commit_transaction().await.unwrap_err();
    assert!(has_label(&err, "TransientTransactionError"), "{err}");
    assert_eq!(c.find_one(doc! { "_id": 1 }).await.unwrap().unwrap().get_i32("n").unwrap(), 1);
}

#[tokio::test]
async fn transaction_conflicts_with_a_plain_write_and_keeps_a_snapshot() {
    let (_h, client) = start().await;
    let c: Collection<Document> = client.database("t").collection("c");
    c.insert_many(vec![doc! { "_id": 1, "n": 0 }, doc! { "_id": 2, "n": 0 }]).await.unwrap();
    let mut s = client.start_session().await.unwrap();
    s.start_transaction().await.unwrap();
    assert_eq!(c.find_one(doc! { "_id": 2 }).session(&mut s).await.unwrap().unwrap().get_i32("n").unwrap(), 0);
    // Someone else changes both documents outside the transaction.
    c.update_many(doc! {}, doc! { "$set": { "n": 5 } }).await.unwrap();
    // The transaction keeps reading its snapshot...
    assert_eq!(c.find_one(doc! { "_id": 2 }).session(&mut s).await.unwrap().unwrap().get_i32("n").unwrap(), 0);
    // ...and cannot overwrite what changed meanwhile.
    c.update_one(doc! { "_id": 2 }, doc! { "$set": { "n": 9 } }).session(&mut s).await.ok();
    let err = s.commit_transaction().await.unwrap_err();
    assert!(has_label(&err, "TransientTransactionError"), "{err}");
    assert_eq!(c.find_one(doc! { "_id": 2 }).await.unwrap().unwrap().get_i32("n").unwrap(), 5);
}

#[tokio::test]
async fn an_error_inside_a_transaction_aborts_it() {
    let (_h, client) = start().await;
    let c: Collection<Document> = client.database("t").collection("c");
    c.insert_one(doc! { "_id": 1 }).await.unwrap();
    let mut s = client.start_session().await.unwrap();
    s.start_transaction().await.unwrap();
    c.insert_one(doc! { "_id": 2 }).session(&mut s).await.unwrap();
    let dup = c.insert_one(doc! { "_id": 1 }).session(&mut s).await.unwrap_err();
    assert_eq!(write_error_code(&dup), Some(11000));
    let err = s.commit_transaction().await.unwrap_err();
    assert_eq!(write_error_code(&err), Some(251), "{err}");
    assert_eq!(count(&c).await, 1, "nothing of the aborted transaction is visible");
}

#[tokio::test]
async fn transaction_creates_collections_with_unique_indexes() {
    let (_h, client) = start().await;
    let db = client.database("t");
    let mut s = client.start_session().await.unwrap();
    s.start_transaction().await.unwrap();
    let c: Collection<Document> = db.collection("fresh");
    c.insert_one(doc! { "email": "a@x.io" }).session(&mut s).await.unwrap();
    db.run_command(
        doc! { "createIndexes": "fresh", "indexes": [{ "key": { "email": 1 }, "name": "email_1", "unique": true }] },
    )
    .session(&mut s)
    .await
    .unwrap();
    s.commit_transaction().await.unwrap();
    assert!(db.list_collection_names().await.unwrap().contains(&"fresh".to_string()));
    let dup = c.insert_one(doc! { "email": "a@x.io" }).await.unwrap_err();
    assert_eq!(write_error_code(&dup), Some(11000));

    // Indexes on an existing collection are not allowed in a transaction.
    s.start_transaction().await.unwrap();
    let err = db
        .run_command(doc! { "createIndexes": "fresh", "indexes": [{ "key": { "x": 1 }, "name": "x_1" }] })
        .session(&mut s)
        .await
        .unwrap_err();
    assert_eq!(write_error_code(&err), Some(263), "{err}");
}

#[tokio::test]
async fn unsupported_commands_are_refused_inside_a_transaction() {
    let (_h, client) = start().await;
    let mut s = client.start_session().await.unwrap();
    s.start_transaction().await.unwrap();
    let err = client.database("t").run_command(doc! { "dropDatabase": 1 }).session(&mut s).await.unwrap_err();
    assert_eq!(write_error_code(&err), Some(263), "{err}");
}

#[tokio::test]
async fn with_transaction_retries_after_a_conflict() {
    let (_h, client) = start().await;
    let c: Collection<Document> = client.database("t").collection("c");
    c.insert_one(doc! { "_id": 1, "n": 0 }).await.unwrap();
    let attempts = std::sync::atomic::AtomicU32::new(0);
    let mut s = client.start_session().await.unwrap();
    s.start_transaction()
        .and_run((&c, &attempts), |session, (c, attempts)| {
            Box::pin(async move {
                let n = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let cur = c.find_one(doc! { "_id": 1 }).session(&mut *session).await?.unwrap().get_i32("n").unwrap();
                if n == 0 {
                    // A concurrent writer sneaks in on the first attempt only.
                    c.update_one(doc! { "_id": 1 }, doc! { "$inc": { "n": 100 } }).await?;
                }
                c.update_one(doc! { "_id": 1 }, doc! { "$set": { "n": cur + 1 } }).session(&mut *session).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(c.find_one(doc! { "_id": 1 }).await.unwrap().unwrap().get_i32("n").unwrap(), 101);
}

#[tokio::test]
async fn committed_transactions_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.redb");
    {
        let storage = localmongo_engine::storage::RedbStorage::open(&path).unwrap();
        let (h, client) = start_with(Engine::with_storage(Box::new(storage)).unwrap()).await;
        let (a, b): (Collection<Document>, Collection<Document>) =
            (client.database("t").collection("a"), client.database("t").collection("b"));
        let mut s = client.start_session().await.unwrap();
        s.start_transaction().await.unwrap();
        a.insert_one(doc! { "_id": 1 }).session(&mut s).await.unwrap();
        b.insert_one(doc! { "_id": 1 }).session(&mut s).await.unwrap();
        s.commit_transaction().await.unwrap();
        s.start_transaction().await.unwrap();
        a.insert_one(doc! { "_id": 2 }).session(&mut s).await.unwrap();
        s.abort_transaction().await.unwrap();
        drop(s);
        client.shutdown().await;
        h.shutdown();
        h.wait().await;
    }
    let storage = localmongo_engine::storage::RedbStorage::open(&path).unwrap();
    let (_h, client) = start_with(Engine::with_storage(Box::new(storage)).unwrap()).await;
    assert_eq!(count(&client.database("t").collection("a")).await, 1);
    assert_eq!(count(&client.database("t").collection("b")).await, 1);
}
