//! Authentication and user-management commands.

use bson::{Binary, Bson, Document, doc};
use localmongo_engine::{MongoError, Result};

use super::{Ctx, ok as ok_reply};
use crate::auth::{self, Mech};

fn binary(ctx: &Ctx, key: &str) -> Result<Vec<u8>> {
    match ctx.cmd.get(key) {
        Some(Bson::Binary(Binary { bytes, .. })) => Ok(bytes.clone()),
        Some(Bson::String(s)) => Ok(s.clone().into_bytes()),
        _ => Err(MongoError::failed_to_parse(format!("BSON field '{key}' is missing but a required field"))),
    }
}

pub fn sasl_start(ctx: &Ctx) -> Result<Document> {
    let mechanism = ctx.cmd.get_str("mechanism").unwrap_or_default();
    let skip_empty =
        ctx.cmd.get_document("options").ok().is_some_and(|o| o.get_bool("skipEmptyExchange").unwrap_or(false));
    let reply =
        auth::sasl_start(&ctx.state.engine, &ctx.conn.auth, ctx.db, mechanism, &binary(ctx, "payload")?, skip_empty)?;
    Ok(reply.to_document())
}

pub fn sasl_continue(ctx: &Ctx) -> Result<Document> {
    let id = ctx.i64("conversationId")?.unwrap_or(0) as i32;
    Ok(auth::sasl_continue(&ctx.conn.auth, id, &binary(ctx, "payload")?)?.to_document())
}

pub fn connection_status(ctx: &Ctx) -> Result<Document> {
    let users: Vec<Bson> = ctx
        .conn
        .auth
        .lock()
        .authenticated
        .iter()
        .map(|(db, user)| Bson::Document(doc! { "user": user.clone(), "db": db.clone() }))
        .collect();
    Ok(doc! {
        "authInfo": { "authenticatedUsers": users, "authenticatedUserRoles": [] },
        "ok": 1.0,
    })
}

/// `{ createUser: "name", pwd: "secret", roles: [...], customData: {...} }`
pub fn create_user(ctx: &Ctx) -> Result<Document> {
    let user = ctx.coll_like("createUser")?;
    let pwd = ctx.cmd.get_str("pwd").map_err(|_| {
        MongoError::bad_value(
            "Must provide a 'pwd' field for all user documents, except those with '$external' as the user's source db",
        )
    })?;
    let roles = auth::normalize_roles(ctx.cmd.get("roles"), ctx.db)?;
    auth::create_user(&ctx.state.engine, ctx.db, &user, pwd, roles, ctx.doc("customData")?)?;
    Ok(ok_reply())
}

pub fn update_user(ctx: &Ctx) -> Result<Document> {
    let user = ctx.coll_like("updateUser")?;
    let roles = ctx.cmd.get("roles").map(|r| auth::normalize_roles(Some(r), ctx.db)).transpose()?;
    auth::update_user(&ctx.state.engine, ctx.db, &user, ctx.cmd.get_str("pwd").ok(), roles, ctx.doc("customData")?)?;
    Ok(ok_reply())
}

pub fn drop_user(ctx: &Ctx) -> Result<Document> {
    let user = ctx.coll_like("dropUser")?;
    if !auth::drop_user(&ctx.state.engine, ctx.db, &user)? {
        return Err(MongoError::new(11, format!("User '{user}@{}' not found", ctx.db)));
    }
    Ok(ok_reply())
}

/// `usersInfo: 1 | "name" | { user, db } | { forAllDBs: true }`, optionally `showCredentials`.
pub fn users_info(ctx: &Ctx) -> Result<Document> {
    let filter = match ctx.cmd.get("usersInfo") {
        Some(Bson::String(name)) => doc! { "user": name.clone(), "db": ctx.db },
        Some(Bson::Document(d)) if d.get_bool("forAllDBs").unwrap_or(false) => doc! {},
        Some(Bson::Document(d)) => doc! {
            "user": d.get_str("user").unwrap_or_default(),
            "db": d.get_str("db").unwrap_or(ctx.db),
        },
        _ => doc! { "db": ctx.db },
    };
    let show_credentials = ctx.bool("showCredentials", false);
    let users: Vec<Bson> = auth::list_users(&ctx.state.engine, filter)?
        .into_iter()
        .map(|mut u| {
            let mechanisms: Vec<Bson> = u
                .get_document("credentials")
                .map(|c| {
                    Mech::ALL
                        .iter()
                        .filter(|m| c.contains_key(m.name()))
                        .map(|m| Bson::String(m.name().into()))
                        .collect()
                })
                .unwrap_or_default();
            u.insert("mechanisms", mechanisms);
            if !show_credentials {
                u.remove("credentials");
            }
            Bson::Document(u)
        })
        .collect();
    Ok(doc! { "users": users, "ok": 1.0 })
}

impl Ctx<'_> {
    /// The string value of the command's first field, e.g. `{createUser: "name"}`.
    fn coll_like(&self, what: &str) -> Result<String> {
        match self.cmd.get(what) {
            Some(Bson::String(s)) if !s.is_empty() => Ok(s.clone()),
            _ => Err(MongoError::type_mismatch(format!("BSON field '{what}' must be a non-empty string"))),
        }
    }
}
