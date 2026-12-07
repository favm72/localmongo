//! SCRAM-SHA-1 / SCRAM-SHA-256 authentication and the user store.
//!
//! LocalMongo never *requires* authentication: a connection without credentials can do
//! everything. But drivers that are given `user:password@` in the connection string run the
//! SCRAM exchange, and a SCRAM client also verifies a signature that only a server that knows the
//! password can produce. So users are real: they live in `admin.system.users` (the same format
//! as MongoDB, so they survive restarts of a persistent instance) and are created with
//! `createUser` or `localmongo user add`.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use bson::spec::BinarySubtype;
use bson::{Binary, Bson, Document, doc};
use hmac::{Hmac, KeyInit, Mac};
use localmongo_engine::{DeleteStatement, Engine, FindRequest, MongoError, Result};
use parking_lot::Mutex;
use sha1::Sha1;
use sha2::{Digest, Sha256};

pub const USERS_COLLECTION: &str = "system.users";
pub const AUTH_FAILED: i32 = 18;
const USER_NOT_FOUND: i32 = 11;
const USER_EXISTS: i32 = 51003;
const MECHANISM_UNAVAILABLE: i32 = 334;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mech {
    Sha1,
    Sha256,
}

impl Mech {
    /// In the order a driver should prefer them.
    pub const ALL: [Mech; 2] = [Mech::Sha256, Mech::Sha1];

    pub fn name(self) -> &'static str {
        match self {
            Mech::Sha1 => "SCRAM-SHA-1",
            Mech::Sha256 => "SCRAM-SHA-256",
        }
    }

    pub fn parse(s: &str) -> Option<Mech> {
        Mech::ALL.into_iter().find(|m| m.name() == s)
    }

    fn iterations(self) -> u32 {
        match self {
            Mech::Sha1 => 10_000,
            Mech::Sha256 => 15_000,
        }
    }

    fn salt_len(self) -> usize {
        match self {
            Mech::Sha1 => 16,
            Mech::Sha256 => 28,
        }
    }

    fn hash(self, data: &[u8]) -> Vec<u8> {
        match self {
            Mech::Sha1 => Sha1::digest(data).to_vec(),
            Mech::Sha256 => Sha256::digest(data).to_vec(),
        }
    }

    fn hmac(self, key: &[u8], data: &[u8]) -> Vec<u8> {
        match self {
            Mech::Sha1 => {
                let mut m = <Hmac<Sha1> as KeyInit>::new_from_slice(key).expect("HMAC accepts any key length");
                m.update(data);
                m.finalize().into_bytes().to_vec()
            }
            Mech::Sha256 => {
                let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("HMAC accepts any key length");
                m.update(data);
                m.finalize().into_bytes().to_vec()
            }
        }
    }

    fn salted_password(self, password: &[u8], salt: &[u8], iterations: u32) -> Vec<u8> {
        match self {
            Mech::Sha1 => {
                let mut out = [0u8; 20];
                pbkdf2::pbkdf2_hmac::<Sha1>(password, salt, iterations, &mut out);
                out.to_vec()
            }
            Mech::Sha256 => {
                let mut out = [0u8; 32];
                pbkdf2::pbkdf2_hmac::<Sha256>(password, salt, iterations, &mut out);
                out.to_vec()
            }
        }
    }

    /// SCRAM-SHA-1 uses MongoDB's digest of the password; SCRAM-SHA-256 the password itself.
    fn scram_password(self, user: &str, password: &str) -> Vec<u8> {
        match self {
            Mech::Sha1 => {
                use md5::Md5;
                let digest = Md5::digest(format!("{user}:mongo:{password}").as_bytes());
                digest.iter().map(|b| format!("{b:02x}")).collect::<String>().into_bytes()
            }
            Mech::Sha256 => password.as_bytes().to_vec(),
        }
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// What the server stores per mechanism: never the password.
#[derive(Clone)]
struct Credential {
    iterations: u32,
    salt: Vec<u8>,
    stored_key: Vec<u8>,
    server_key: Vec<u8>,
}

impl Credential {
    fn derive(mech: Mech, user: &str, password: &str) -> Credential {
        let mut salt = vec![0u8; mech.salt_len()];
        rand::fill(&mut salt[..]);
        let iterations = mech.iterations();
        let salted = mech.salted_password(&mech.scram_password(user, password), &salt, iterations);
        let client_key = mech.hmac(&salted, b"Client Key");
        Credential {
            iterations,
            salt,
            stored_key: mech.hash(&client_key),
            server_key: mech.hmac(&salted, b"Server Key"),
        }
    }

    fn to_document(&self) -> Document {
        doc! {
            "iterationCount": self.iterations as i32,
            "salt": B64.encode(&self.salt),
            "storedKey": B64.encode(&self.stored_key),
            "serverKey": B64.encode(&self.server_key),
        }
    }

    fn from_document(d: &Document) -> Option<Credential> {
        let b64 = |k: &str| d.get_str(k).ok().and_then(|s| B64.decode(s).ok());
        Some(Credential {
            iterations: d.get_i32("iterationCount").ok()? as u32,
            salt: b64("salt")?,
            stored_key: b64("storedKey")?,
            server_key: b64("serverKey")?,
        })
    }
}

// ---------------------------------------------------------------------------------------------
// User store
// ---------------------------------------------------------------------------------------------

fn auth_failed() -> MongoError {
    MongoError::new(AUTH_FAILED, "Authentication failed.")
}

pub fn user_id(db: &str, user: &str) -> String {
    format!("{db}.{user}")
}

fn credentials_for(user: &str, password: &str) -> Document {
    let mut d = Document::new();
    for m in Mech::ALL {
        d.insert(m.name(), Credential::derive(m, user, password).to_document());
    }
    d
}

/// The user `user` of database `db`. When there is none, the same name in any other database:
/// a URI like `mongodb://dev:dev@host/mydb` uses `mydb` as the authentication database, while the
/// user was most likely created in `admin`. MongoDB would refuse that; a local dev server is
/// friendlier.
pub fn find_user(engine: &Engine, db: &str, user: &str) -> Result<Option<Document>> {
    for filter in [doc! { "user": user, "db": db }, doc! { "user": user }] {
        let found =
            engine.find("admin", USERS_COLLECTION, &FindRequest { filter, limit: Some(1), ..Default::default() })?;
        if let Some(d) = found.into_iter().next() {
            return Ok(Some(d));
        }
    }
    Ok(None)
}

pub fn list_users(engine: &Engine, filter: Document) -> Result<Vec<Document>> {
    engine.find("admin", USERS_COLLECTION, &FindRequest { filter, sort: Some(doc! { "_id": 1 }), ..Default::default() })
}

/// Normalizes `roles` (strings or `{role, db}`) to `[{role, db}]`.
pub fn normalize_roles(roles: Option<&Bson>, db: &str) -> Result<Vec<Bson>> {
    let Some(Bson::Array(items)) = roles else {
        return match roles {
            None | Some(Bson::Null) => Ok(vec![]),
            Some(_) => Err(MongoError::type_mismatch("BSON field 'roles' must be an array")),
        };
    };
    items
        .iter()
        .map(|r| match r {
            Bson::String(role) => Ok(Bson::Document(doc! { "role": role.clone(), "db": db })),
            Bson::Document(d) if d.get_str("role").is_ok() => Ok(Bson::Document(doc! {
                "role": d.get_str("role").unwrap_or_default(),
                "db": d.get_str("db").unwrap_or(db),
            })),
            _ => Err(MongoError::bad_value("roles must be role names or { role, db } documents")),
        })
        .collect()
}

pub fn create_user(
    engine: &Engine,
    db: &str,
    user: &str,
    password: &str,
    roles: Vec<Bson>,
    custom_data: Option<Document>,
) -> Result<()> {
    if user.is_empty() {
        return Err(MongoError::bad_value("User name must not be empty"));
    }
    if password.is_empty() {
        return Err(MongoError::bad_value("User passwords must not be empty"));
    }
    localmongo_engine::engine::validate_db_name(db)?;
    let id = user_id(db, user);
    let existing =
        engine.find("admin", USERS_COLLECTION, &FindRequest { filter: doc! { "_id": &id }, ..Default::default() })?;
    if !existing.is_empty() {
        return Err(MongoError::new(USER_EXISTS, format!("User \"{user}@{db}\" already exists")));
    }
    let mut d = doc! {
        "_id": &id,
        "userId": Bson::Binary(Binary { subtype: BinarySubtype::Uuid, bytes: new_uuid() }),
        "user": user,
        "db": db,
        "credentials": credentials_for(user, password),
        "roles": roles,
    };
    if let Some(c) = custom_data {
        d.insert("customData", c);
    }
    let res = engine.insert_many("admin", USERS_COLLECTION, vec![d], true)?;
    match res.errors.into_iter().next() {
        Some((_, e)) => Err(e),
        None => Ok(()),
    }
}

/// Creates the user, or changes its password when it already exists (used by `--user`).
pub fn upsert_user(engine: &Engine, db: &str, user: &str, password: &str) -> Result<()> {
    match create_user(engine, db, user, password, vec![], None) {
        Err(e) if e.code == USER_EXISTS => update_user(engine, db, user, Some(password), None, None),
        other => other,
    }
}

pub fn update_user(
    engine: &Engine,
    db: &str,
    user: &str,
    password: Option<&str>,
    roles: Option<Vec<Bson>>,
    custom_data: Option<Document>,
) -> Result<()> {
    let id = user_id(db, user);
    let Some(mut d) = engine
        .find("admin", USERS_COLLECTION, &FindRequest { filter: doc! { "_id": &id }, ..Default::default() })?
        .into_iter()
        .next()
    else {
        return Err(MongoError::new(USER_NOT_FOUND, format!("User '{user}@{db}' not found")));
    };
    if let Some(p) = password {
        if p.is_empty() {
            return Err(MongoError::bad_value("User passwords must not be empty"));
        }
        d.insert("credentials", credentials_for(user, p));
    }
    if let Some(r) = roles {
        d.insert("roles", r);
    }
    if let Some(c) = custom_data {
        d.insert("customData", c);
    }
    drop_user(engine, db, user)?;
    engine.insert_many("admin", USERS_COLLECTION, vec![d], true)?;
    Ok(())
}

/// Returns whether the user existed.
pub fn drop_user(engine: &Engine, db: &str, user: &str) -> Result<bool> {
    let res = engine.delete(
        "admin",
        USERS_COLLECTION,
        vec![DeleteStatement { q: doc! { "_id": user_id(db, user) }, limit_one: true, hint: None }],
        true,
    )?;
    Ok(res.n > 0)
}

fn new_uuid() -> Vec<u8> {
    let mut id: [u8; 16] = rand::random();
    id[6] = (id[6] & 0x0f) | 0x40;
    id[8] = (id[8] & 0x3f) | 0x80;
    id.to_vec()
}

// ---------------------------------------------------------------------------------------------
// SCRAM conversation (server side, RFC 5802 / RFC 7677 as used by MongoDB)
// ---------------------------------------------------------------------------------------------

/// What one connection knows about authentication.
#[derive(Default)]
pub struct ConnAuth {
    conversation: Option<Conversation>,
    next_conversation_id: i32,
    /// `(database, user)` pairs that completed the exchange.
    pub authenticated: Vec<(String, String)>,
}

enum Stage {
    AwaitProof,
    AwaitEmpty,
}

struct Conversation {
    id: i32,
    mech: Mech,
    db: String,
    user: String,
    credential: Credential,
    client_first_bare: String,
    server_first: String,
    nonce: String,
    skip_empty_exchange: bool,
    stage: Stage,
}

pub struct SaslReply {
    pub conversation_id: i32,
    pub done: bool,
    pub payload: Vec<u8>,
}

impl SaslReply {
    pub fn to_document(&self) -> Document {
        doc! {
            "conversationId": self.conversation_id,
            "done": self.done,
            "payload": Binary { subtype: BinarySubtype::Generic, bytes: self.payload.clone() },
            "ok": 1.0,
        }
    }
}

fn unescape_user(s: &str) -> String {
    s.replace("=2C", ",").replace("=3D", "=")
}

fn attribute(message: &str, key: char) -> Option<&str> {
    message.split(',').find_map(|p| p.strip_prefix(key).and_then(|r| r.strip_prefix('=')))
}

pub fn sasl_start(
    engine: &Engine,
    state: &Mutex<ConnAuth>,
    auth_db: &str,
    mechanism: &str,
    payload: &[u8],
    skip_empty_exchange: bool,
) -> Result<SaslReply> {
    let mech = Mech::parse(mechanism).ok_or_else(|| {
        MongoError::new(
            MECHANISM_UNAVAILABLE,
            format!("Unsupported mechanism {mechanism}: LocalMongo supports SCRAM-SHA-256 and SCRAM-SHA-1"),
        )
    })?;
    let first = std::str::from_utf8(payload).map_err(|_| auth_failed())?;
    let bare = first
        .strip_prefix("n,,")
        .or_else(|| first.strip_prefix("y,,"))
        .ok_or_else(|| MongoError::new(AUTH_FAILED, "Unsupported SCRAM channel binding or authorization identity"))?;
    let user = attribute(bare, 'n').map(unescape_user).ok_or_else(auth_failed)?;
    let client_nonce = attribute(bare, 'r').ok_or_else(auth_failed)?;

    let stored = find_user(engine, auth_db, &user)?.ok_or_else(auth_failed)?;
    let credential = stored
        .get_document("credentials")
        .ok()
        .and_then(|c| c.get_document(mech.name()).ok())
        .and_then(Credential::from_document)
        .ok_or_else(|| MongoError::new(AUTH_FAILED, format!("User has no {} credentials", mech.name())))?;
    let user_db = stored.get_str("db").unwrap_or(auth_db).to_string();

    let mut server_nonce = [0u8; 18];
    rand::fill(&mut server_nonce[..]);
    let nonce = format!("{client_nonce}{}", B64.encode(server_nonce));
    let server_first = format!("r={nonce},s={},i={}", B64.encode(&credential.salt), credential.iterations);

    let mut s = state.lock();
    s.next_conversation_id += 1;
    let id = s.next_conversation_id;
    let reply = SaslReply { conversation_id: id, done: false, payload: server_first.clone().into_bytes() };
    s.conversation = Some(Conversation {
        id,
        mech,
        db: user_db,
        user,
        credential,
        client_first_bare: bare.to_string(),
        server_first,
        nonce,
        skip_empty_exchange,
        stage: Stage::AwaitProof,
    });
    Ok(reply)
}

pub fn sasl_continue(state: &Mutex<ConnAuth>, conversation_id: i32, payload: &[u8]) -> Result<SaslReply> {
    let mut s = state.lock();
    let conv = match s.conversation.take() {
        Some(c) if c.id == conversation_id => c,
        _ => return Err(MongoError::new(AUTH_FAILED, "No SASL session state found")),
    };
    match conv.stage {
        Stage::AwaitEmpty => Ok(SaslReply { conversation_id, done: true, payload: vec![] }),
        Stage::AwaitProof => {
            let last = std::str::from_utf8(payload).map_err(|_| auth_failed())?;
            let (without_proof, proof_b64) = last.rsplit_once(",p=").ok_or_else(auth_failed)?;
            if attribute(without_proof, 'r') != Some(conv.nonce.as_str()) {
                return Err(auth_failed());
            }
            let proof = B64.decode(proof_b64).map_err(|_| auth_failed())?;
            let auth_message = format!("{},{},{}", conv.client_first_bare, conv.server_first, without_proof);
            let m = conv.mech;
            let client_signature = m.hmac(&conv.credential.stored_key, auth_message.as_bytes());
            if proof.len() != client_signature.len() {
                return Err(auth_failed());
            }
            let client_key: Vec<u8> = proof.iter().zip(&client_signature).map(|(p, s)| p ^ s).collect();
            if !constant_time_eq(&m.hash(&client_key), &conv.credential.stored_key) {
                return Err(auth_failed());
            }
            let server_signature = m.hmac(&conv.credential.server_key, auth_message.as_bytes());
            let identity = (conv.db.clone(), conv.user.clone());
            if !s.authenticated.contains(&identity) {
                s.authenticated.push(identity);
            }
            let done = conv.skip_empty_exchange;
            if !done {
                s.conversation = Some(Conversation { stage: Stage::AwaitEmpty, ..conv });
            }
            Ok(SaslReply { conversation_id, done, payload: format!("v={}", B64.encode(server_signature)).into_bytes() })
        }
    }
}
