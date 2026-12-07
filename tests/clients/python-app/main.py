"""Runs the official PyMongo driver against LocalMongo and reports which features work.

    uv run main.py                                  # your regular, persistent "default" instance (port 27017)
    uv run main.py --uri mongodb://127.0.0.1:28000/ # another running server
    uv run main.py --json results.json              # also writes the results as JSON

This is a regular client of the persistent development instance: if nothing listens on 27017 it
runs `localmongo start` first, and it never stops the instance. It only touches its own database
(clients_python), which it drops after every check. For tests with throwaway servers, see
../python-tests.

Every check is either "core" (LocalMongo supports it: a failure is a regression) or a known gap
(LocalMongo does not support it yet: a failure is expected, a pass means the gap was closed).
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import json
import os
import re
import subprocess
import sys
import time
import traceback
from decimal import Decimal
from pathlib import Path
from typing import Callable

import gridfs
import pymongo
from bson import Binary, Decimal128, Int64, ObjectId
from bson.codec_options import CodecOptions
from pymongo import MongoClient
from pymongo.collation import Collation
from pymongo.errors import DuplicateKeyError, OperationFailure, ServerSelectionTimeoutError
from pymongo.operations import DeleteOne, InsertOne, ReplaceOne, UpdateMany, UpdateOne

DB_NAME = "clients_python"

# ----------------------------------------------------------------------------------------------
# Check registry
# ----------------------------------------------------------------------------------------------

Check = Callable[[pymongo.database.Database, MongoClient], None]
CHECKS: list[tuple[str, str | None, Check]] = []


def check(name: str, gap: str | None = None):
    """Registers a check. `gap` describes a feature LocalMongo is known not to support yet."""

    def register(fn: Check) -> Check:
        CHECKS.append((name, gap, fn))
        return fn

    return register


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def expect_eq(actual, expected, what: str) -> None:
    if actual != expected:
        raise AssertionError(f"{what}: expected {expected!r}, got {actual!r}")


# ----------------------------------------------------------------------------------------------
# Core features
# ----------------------------------------------------------------------------------------------


@check("connect.handshake")
def _(db, client):
    expect_eq(client.admin.command("ping")["ok"], 1.0, "ping ok")
    hello = client.admin.command("hello")
    expect(hello["isWritablePrimary"], "hello.isWritablePrimary")
    expect(hello["maxWireVersion"] >= 17, f"maxWireVersion {hello['maxWireVersion']}")
    version = client.server_info()["version"]
    expect(version.startswith("7."), f"buildInfo version {version}")


@check("crud.insert_find")
def _(db, client):
    c = db.people
    res = c.insert_one({"name": "Ana", "age": 31})
    expect(isinstance(res.inserted_id, ObjectId), "insert_one generates an ObjectId")
    many = c.insert_many([{"name": "Bob", "age": 25}, {"name": "Cy", "age": 40}])
    expect_eq(len(many.inserted_ids), 2, "insert_many ids")
    doc = c.find_one({"_id": res.inserted_id})
    expect_eq(doc["name"], "Ana", "find_one by _id")
    expect_eq(c.find_one({"name": "nobody"}), None, "find_one miss")


@check("crud.query_operators")
def _(db, client):
    c = db.products
    c.insert_many(
        [
            {"sku": "A1", "price": 10, "tags": ["red", "small"], "stock": {"qty": 5}},
            {"sku": "A2", "price": 25, "tags": ["blue"], "stock": {"qty": 0}},
            {"sku": "B1", "price": 40, "tags": ["red", "large"]},
            {"sku": "B2", "price": 55, "tags": [], "stock": {"qty": 12}, "discontinued": True},
        ]
    )
    skus = lambda f, **kw: [d["sku"] for d in c.find(f, **kw)]  # noqa: E731
    expect_eq(skus({"price": {"$gte": 25, "$lt": 55}}, sort=[("sku", 1)]), ["A2", "B1"], "$gte/$lt")
    expect_eq(skus({"sku": {"$in": ["A1", "B2"]}}, sort=[("sku", 1)]), ["A1", "B2"], "$in")
    expect_eq(skus({"tags": "red"}, sort=[("sku", 1)]), ["A1", "B1"], "array contains")
    expect_eq(skus({"sku": {"$regex": "^b", "$options": "i"}}, sort=[("sku", 1)]), ["B1", "B2"], "$regex")
    expect_eq(skus({"stock": {"$exists": False}}), ["B1"], "$exists")
    expect_eq(skus({"stock.qty": {"$gt": 1}}, sort=[("sku", 1)]), ["A1", "B2"], "dotted path")
    expect_eq(skus({"tags": {"$size": 0}}), ["B2"], "$size")
    expect_eq(skus({"$or": [{"price": 10}, {"discontinued": True}]}, sort=[("sku", 1)]), ["A1", "B2"], "$or")
    expect_eq(skus({"$expr": {"$gt": ["$price", 30]}}, sort=[("sku", 1)]), ["B1", "B2"], "$expr")
    expect_eq(skus({}, sort=[("price", -1)], skip=1, limit=2), ["B1", "A2"], "sort/skip/limit")
    proj = c.find_one({"sku": "A1"}, {"_id": 0, "sku": 1, "stock.qty": 1})
    expect_eq(proj, {"sku": "A1", "stock": {"qty": 5}}, "projection")


@check("crud.cursor_getmore")
def _(db, client):
    c = db.many
    c.insert_many([{"i": i} for i in range(250)])
    seen = [d["i"] for d in c.find({}, batch_size=20).sort("i", 1)]
    expect_eq(seen, list(range(250)), "all 250 docs through getMore")
    cur = c.find({}, batch_size=10)
    next(cur)
    cur.close()  # killCursors


@check("crud.update")
def _(db, client):
    c = db.counters
    c.insert_many([{"_id": "a", "n": 1, "tier": "free"}, {"_id": "b", "n": 2, "tier": "free"}])
    r = c.update_one({"_id": "a"}, {"$inc": {"n": 5}, "$set": {"touched": True}})
    expect_eq((r.matched_count, r.modified_count), (1, 1), "update_one counts")
    expect_eq(c.find_one({"_id": "a"})["n"], 6, "$inc")
    r = c.update_many({"tier": "free"}, {"$set": {"tier": "pro"}, "$currentDate": {"at": True}})
    expect_eq(r.modified_count, 2, "update_many")
    r = c.update_one({"_id": "z"}, {"$set": {"n": 0}, "$setOnInsert": {"new": True}}, upsert=True)
    expect_eq(r.upserted_id, "z", "upsert id")
    expect_eq(c.find_one({"_id": "z"})["new"], True, "$setOnInsert")
    c.update_one({"_id": "a"}, {"$unset": {"touched": ""}, "$rename": {"tier": "plan"}})
    doc = c.find_one({"_id": "a"})
    expect("touched" not in doc and doc["plan"] == "pro", f"$unset/$rename: {doc}")
    c.update_one({"_id": "b"}, [{"$set": {"double": {"$multiply": ["$n", 2]}}}])
    expect_eq(c.find_one({"_id": "b"})["double"], 4, "pipeline update")


@check("crud.replace")
def _(db, client):
    c = db.replace
    c.insert_one({"_id": 1, "a": 1, "b": 2})
    r = c.replace_one({"_id": 1}, {"c": 3})
    expect_eq(r.modified_count, 1, "replace_one")
    expect_eq(c.find_one({"_id": 1}), {"_id": 1, "c": 3}, "replaced document")


@check("crud.find_and_modify")
def _(db, client):
    c = db.jobs
    c.insert_many([{"_id": i, "state": "queued", "prio": i} for i in range(3)])
    doc = c.find_one_and_update(
        {"state": "queued"},
        {"$set": {"state": "running"}},
        sort=[("prio", -1)],
        return_document=pymongo.ReturnDocument.AFTER,
    )
    expect_eq((doc["_id"], doc["state"]), (2, "running"), "find_one_and_update AFTER")
    gone = c.find_one_and_delete({"_id": 0})
    expect_eq(gone["_id"], 0, "find_one_and_delete")
    old = c.find_one_and_replace({"_id": 1}, {"state": "done"})
    expect_eq(old["state"], "queued", "find_one_and_replace returns BEFORE")


@check("crud.delete")
def _(db, client):
    c = db.trash
    c.insert_many([{"k": i % 3} for i in range(9)])
    expect_eq(c.delete_one({"k": 0}).deleted_count, 1, "delete_one")
    expect_eq(c.delete_many({"k": 1}).deleted_count, 3, "delete_many")
    expect_eq(c.count_documents({}), 5, "remaining")


@check("crud.array_updates")
def _(db, client):
    c = db.arrays
    c.insert_one({"_id": 1, "scores": [5, 8], "tags": ["a"], "items": [{"n": "x", "q": 1}, {"n": "y", "q": 2}]})
    c.update_one({"_id": 1}, {"$push": {"scores": {"$each": [9, 1], "$sort": -1, "$slice": 3}}})
    c.update_one({"_id": 1}, {"$addToSet": {"tags": {"$each": ["a", "b"]}}})
    c.update_one({"_id": 1}, {"$pull": {"scores": {"$lt": 6}}})
    c.update_one({"_id": 1, "items.n": "x"}, {"$inc": {"items.$.q": 10}})
    c.update_one({"_id": 1}, {"$set": {"items.$[it].flag": True}}, array_filters=[{"it.q": {"$gte": 2}}])
    doc = c.find_one({"_id": 1})
    expect_eq(doc["scores"], [9, 8], "$push $each/$sort/$slice + $pull")
    expect_eq(doc["tags"], ["a", "b"], "$addToSet $each")
    expect_eq(doc["items"], [{"n": "x", "q": 11, "flag": True}, {"n": "y", "q": 2, "flag": True}], "positional/arrayFilters")


@check("crud.bulk_write")
def _(db, client):
    c = db.bulk
    r = c.bulk_write(
        [
            InsertOne({"_id": 1, "v": 1}),
            InsertOne({"_id": 2, "v": 2}),
            UpdateOne({"_id": 1}, {"$set": {"v": 10}}),
            UpdateMany({}, {"$inc": {"v": 1}}),
            ReplaceOne({"_id": 3}, {"v": 3}, upsert=True),
            DeleteOne({"_id": 2}),
        ]
    )
    expect_eq((r.inserted_count, r.modified_count, r.upserted_count, r.deleted_count), (2, 3, 1, 1), "bulk counts")
    try:
        c.bulk_write([InsertOne({"_id": 1}), InsertOne({"_id": 4})], ordered=False)
        raise AssertionError("expected BulkWriteError")
    except pymongo.errors.BulkWriteError as e:
        expect_eq(e.details["nInserted"], 1, "unordered bulk continues after a duplicate")


@check("crud.count_distinct")
def _(db, client):
    c = db.orders
    c.insert_many([{"city": city, "total": t} for city, t in [("Lima", 10), ("Quito", 5), ("Lima", 7), ("Cusco", 1)]])
    expect_eq(c.count_documents({"city": "Lima"}), 2, "count_documents")
    expect_eq(c.count_documents({}, skip=1, limit=2), 2, "count_documents skip/limit")
    expect_eq(c.estimated_document_count(), 4, "estimated_document_count")
    expect_eq(sorted(c.distinct("city")), ["Cusco", "Lima", "Quito"], "distinct")
    expect_eq(sorted(c.distinct("city", {"total": {"$gt": 4}})), ["Lima", "Quito"], "distinct with filter")


@check("types.roundtrip")
def _(db, client):
    c = db.get_collection("types", codec_options=CodecOptions(tz_aware=True))
    now = dt.datetime(2024, 5, 6, 7, 8, 9, 123000, tzinfo=dt.timezone.utc)
    oid = ObjectId()
    doc = {
        "_id": oid,
        "int32": 7,
        "int64": Int64(2**40),
        "double": 1.5,
        "decimal": Decimal128(Decimal("12345.6789")),
        "string": "ñandú 日本",
        "bool": False,
        "null": None,
        "date": now,
        "binary": Binary(b"\x00\x01\x02", 0),
        "uuid": Binary(b"\x12" * 16, 4),
        "nested": {"arr": [1, [2, 3], {"x": None}]},
    }
    c.insert_one(doc)
    back = c.find_one({"_id": oid})
    expect_eq(back, doc | {"binary": b"\x00\x01\x02"}, "round-tripped document")  # PyMongo decodes subtype 0 as bytes
    expect_eq(list(back), list(doc), "field order preserved")
    expect_eq(c.count_documents({"date": {"$gte": now - dt.timedelta(seconds=1)}}), 1, "date query")
    expect_eq(c.count_documents({"int64": {"$gt": 2**39}}), 1, "int64 query")
    expect_eq(c.count_documents({"decimal": {"$type": "decimal"}}), 1, "$type decimal")


@check("agg.group_sort")
def _(db, client):
    c = db.sales
    c.insert_many(
        [{"item": i, "qty": q, "price": p} for i, q, p in [("a", 2, 10), ("b", 1, 20), ("a", 3, 10), ("c", 5, 1)]]
    )
    out = list(
        c.aggregate(
            [
                {"$match": {"qty": {"$gte": 1}}},
                {"$group": {"_id": "$item", "total": {"$sum": {"$multiply": ["$qty", "$price"]}}, "n": {"$sum": 1}}},
                {"$sort": {"total": -1}},
                {"$project": {"_id": 0, "item": "$_id", "total": 1, "n": 1}},
            ]
        )
    )
    expect_eq(out, [{"total": 50, "n": 2, "item": "a"}, {"total": 20, "n": 1, "item": "b"}, {"total": 5, "n": 1, "item": "c"}], "group/sort/project")


@check("agg.lookup_unwind")
def _(db, client):
    db.authors.insert_many([{"_id": 1, "name": "Borges"}, {"_id": 2, "name": "Vargas Llosa"}])
    db.books.insert_many([{"t": "Ficciones", "a": 1}, {"t": "El Aleph", "a": 1}, {"t": "La ciudad y los perros", "a": 2}])
    out = list(
        db.authors.aggregate(
            [
                {"$lookup": {"from": "books", "localField": "_id", "foreignField": "a", "as": "books"}},
                {"$unwind": "$books"},
                {"$group": {"_id": "$name", "titles": {"$push": "$books.t"}}},
                {"$sort": {"_id": 1}},
            ]
        )
    )
    expect_eq(out, [{"_id": "Borges", "titles": ["Ficciones", "El Aleph"]}, {"_id": "Vargas Llosa", "titles": ["La ciudad y los perros"]}], "lookup/unwind")


@check("agg.facet_unionwith")
def _(db, client):
    db.fa.insert_many([{"v": v, "k": "x" if v % 2 else "y"} for v in range(6)])
    db.fb.insert_many([{"v": 100}])
    out = list(
        db.fa.aggregate(
            [
                {"$unionWith": "fb"},
                {"$facet": {"count": [{"$count": "n"}], "byK": [{"$sortByCount": "$k"}], "max": [{"$group": {"_id": None, "m": {"$max": "$v"}}}]}},
            ]
        )
    )[0]
    expect_eq(out["count"], [{"n": 7}], "$count")
    expect_eq({d["_id"]: d["count"] for d in out["byK"]}, {"x": 3, "y": 3, None: 1}, "$sortByCount")
    expect_eq(out["max"][0]["m"], 100, "$unionWith")


@check("agg.out_merge")
def _(db, client):
    db.src.insert_many([{"_id": i, "v": i} for i in range(4)])
    list(db.src.aggregate([{"$match": {"v": {"$gte": 2}}}, {"$out": "dst"}]))
    expect_eq(db.dst.count_documents({}), 2, "$out")
    list(db.src.aggregate([{"$match": {"v": 0}}, {"$merge": {"into": "dst"}}]))
    expect_eq(sorted(d["_id"] for d in db.dst.find()), [0, 2, 3], "$merge")


@check("index.unique")
def _(db, client):
    c = db.users
    name = c.create_index([("email", 1)], unique=True)
    expect_eq(name, "email_1", "index name")
    c.insert_one({"email": "a@x.io"})
    try:
        c.insert_one({"email": "a@x.io"})
        raise AssertionError("expected DuplicateKeyError")
    except DuplicateKeyError as e:
        expect_eq(e.code, 11000, "E11000 code")
        expect_eq(e.details.get("keyValue"), {"email": "a@x.io"}, "keyValue")


@check("index.list_drop")
def _(db, client):
    c = db.indexed
    c.insert_one({"a": 1, "b": 2})
    c.create_indexes([pymongo.IndexModel([("a", 1), ("b", -1)], name="a_b"), pymongo.IndexModel("b")])
    names = sorted(ix["name"] for ix in c.list_indexes())
    expect_eq(names, ["_id_", "a_b", "b_1"], "list_indexes")
    c.drop_index("a_b")
    expect_eq(sorted(c.index_information()), ["_id_", "b_1"], "drop_index")
    c.drop_indexes()
    expect_eq(list(c.index_information()), ["_id_"], "drop_indexes")


@check("index.ttl_partial")
def _(db, client):
    c = db.sessions
    c.create_index("createdAt", expireAfterSeconds=3600)
    c.create_index("user", partialFilterExpression={"active": True}, unique=True)
    c.insert_many([{"user": "u1", "active": False}, {"user": "u1", "active": False}, {"user": "u1", "active": True}])
    info = c.index_information()
    expect_eq(info["createdAt_1"]["expireAfterSeconds"], 3600, "TTL option")
    expect("partialFilterExpression" in info["user_1"], "partial option")


@check("admin.databases_collections")
def _(db, client):
    db.create_collection("explicit")
    db.implicit.insert_one({})
    expect(DB_NAME in client.list_database_names(), "list_database_names")
    names = db.list_collection_names()
    expect("explicit" in names and "implicit" in names, f"list_collection_names: {names}")
    try:
        db.create_collection("explicit")
        raise AssertionError("expected NamespaceExists")
    except pymongo.errors.CollectionInvalid:
        pass


@check("admin.rename_drop")
def _(db, client):
    db.old_name.insert_one({"x": 1})
    db.old_name.rename("new_name")
    names = db.list_collection_names()
    expect("new_name" in names and "old_name" not in names, f"rename: {names}")
    db.new_name.drop()
    expect("new_name" not in db.list_collection_names(), "drop")
    client.drop_database("clients_python_tmp")


@check("admin.stats_commands")
def _(db, client):
    db.statted.insert_many([{"x": i} for i in range(3)])
    stats = db.command("dbStats")
    expect(stats["collections"] >= 1, f"dbStats: {stats}")
    coll = db.command("collStats", "statted")
    expect_eq(coll["count"], 3, "collStats count")
    expect_eq(db.command("validate", "statted")["valid"], True, "validate")
    plan = db.statted.find({"x": 1}).explain()
    expect("queryPlanner" in plan, "explain")


@check("gridfs.roundtrip")
def _(db, client):
    bucket = gridfs.GridFSBucket(db)
    payload = os.urandom(600_000)  # several 255 KiB chunks
    file_id = bucket.upload_from_stream("big.bin", io.BytesIO(payload), metadata={"kind": "test"})
    out = io.BytesIO()
    bucket.download_to_stream(file_id, out)
    expect(out.getvalue() == payload, "downloaded bytes match")
    expect_eq([f.filename for f in bucket.find({"metadata.kind": "test"})], ["big.bin"], "bucket.find")
    bucket.delete(file_id)
    expect_eq(db["fs.chunks"].count_documents({}), 0, "chunks deleted")


# ----------------------------------------------------------------------------------------------
# Known gaps: these are expected to fail until LocalMongo implements them
# ----------------------------------------------------------------------------------------------


@check("txn.commit_abort")
def _(db, client):
    db.tx.insert_one({"_id": 0})
    with client.start_session() as s:
        with s.start_transaction():
            db.tx.insert_one({"_id": 1}, session=s)
            db.tx.update_one({"_id": 0}, {"$set": {"seen": True}}, session=s)
            expect_eq(db.tx.count_documents({}), 1, "uncommitted writes are invisible outside the transaction")
            expect_eq(db.tx.count_documents({}, session=s), 2, "the transaction reads its own writes")
    expect_eq(db.tx.count_documents({}), 2, "committed")
    with client.start_session() as s:
        s.start_transaction()
        db.tx.insert_one({"_id": 2}, session=s)
        s.abort_transaction()
    expect_eq(db.tx.count_documents({}), 2, "an aborted transaction leaves nothing behind")


@check("gap.change_streams", gap="change streams (needs replica-set mode)")
def _(db, client):
    with db.watched.watch(max_await_time_ms=500) as stream:
        db.watched.insert_one({"x": 1})
        change = stream.try_next() or stream.try_next()
        expect(change is not None and change["operationType"] == "insert", f"change event: {change}")


@check("gap.text_search", gap="$text search")
def _(db, client):
    db.articles.create_index([("body", "text")])
    db.articles.insert_many([{"body": "the quick brown fox"}, {"body": "lazy dogs sleep"}])
    hits = list(db.articles.find({"$text": {"$search": "fox"}}))
    expect_eq(len(hits), 1, "$text hits")


@check("gap.collation", gap="collations (case-insensitive compare)")
def _(db, client):
    db.coll_ci.insert_many([{"n": "Ana"}, {"n": "ana"}, {"n": "Bob"}])
    hits = db.coll_ci.count_documents({"n": "ANA"}, collation=Collation("en", strength=2))
    expect_eq(hits, 2, "case-insensitive matches")


@check("gap.geo_near", gap="geospatial queries")
def _(db, client):
    db.places.create_index([("loc", "2dsphere")])
    db.places.insert_many(
        [{"n": "near", "loc": {"type": "Point", "coordinates": [-77.03, -12.04]}}, {"n": "far", "loc": {"type": "Point", "coordinates": [2.35, 48.85]}}]
    )
    near = db.places.find_one({"loc": {"$near": {"$geometry": {"type": "Point", "coordinates": [-77.0, -12.0]}, "$maxDistance": 50_000}}})
    expect(near is not None and near["n"] == "near", f"$near: {near}")


@check("gap.views", gap="views")
def _(db, client):
    db.vsrc.insert_many([{"v": 1}, {"v": 2}])
    db.create_collection("big_v", viewOn="vsrc", pipeline=[{"$match": {"v": {"$gt": 1}}}])
    expect_eq(db.big_v.count_documents({}), 1, "view filters")


@check("gap.capped", gap="capped collections")
def _(db, client):
    c = db.create_collection("capped_log", capped=True, size=4096, max=3)
    c.insert_many([{"i": i} for i in range(5)])
    expect_eq([d["i"] for d in c.find()], [2, 3, 4], "capped keeps newest 3")


@check("gap.timeseries", gap="time-series collections")
def _(db, client):
    db.create_collection("metrics", timeseries={"timeField": "ts", "metaField": "sensor"})
    info = next(db.list_collections(filter={"name": "metrics"}))
    expect_eq(info["type"], "timeseries", "collection type")


@check("gap.where", gap="$where / server-side JavaScript")
def _(db, client):
    db.js.insert_many([{"a": 1, "b": 1}, {"a": 1, "b": 2}])
    expect_eq(db.js.count_documents({"$where": "this.a == this.b"}), 1, "$where")


@check("gap.regex_lookahead", gap="PCRE look-around in $regex")
def _(db, client):
    db.rx.insert_many([{"s": "foobar"}, {"s": "foobaz"}])
    expect_eq(db.rx.count_documents({"s": {"$regex": "foo(?=bar)"}}), 1, "look-ahead")


@check("gap.agg_bucket", gap="$bucket / $bucketAuto")
def _(db, client):
    db.bk.insert_many([{"p": p} for p in (1, 5, 12, 30)])
    out = list(db.bk.aggregate([{"$bucket": {"groupBy": "$p", "boundaries": [0, 10, 100]}}]))
    expect_eq(out, [{"_id": 0, "count": 2}, {"_id": 10, "count": 2}], "$bucket")


@check("gap.agg_graph_lookup", gap="$graphLookup")
def _(db, client):
    db.emp.insert_many([{"_id": 1, "boss": None}, {"_id": 2, "boss": 1}, {"_id": 3, "boss": 2}])
    out = list(db.emp.aggregate([{"$match": {"_id": 3}}, {"$graphLookup": {"from": "emp", "startWith": "$boss", "connectFromField": "boss", "connectToField": "_id", "as": "chain"}}]))
    expect_eq(len(out[0]["chain"]), 2, "management chain")


@check("gap.agg_window_fields", gap="$setWindowFields")
def _(db, client):
    db.win.insert_many([{"d": i, "v": i * 10} for i in range(3)])
    out = list(db.win.aggregate([{"$setWindowFields": {"sortBy": {"d": 1}, "output": {"run": {"$sum": "$v", "window": {"documents": ["unbounded", "current"]}}}}}]))
    expect_eq([d["run"] for d in out], [0, 10, 30], "running total")


@check("auth.scram")
def _(db, client):
    # A production-style URI with credentials: LocalMongo never enforces auth, but it knows the users.
    try:
        client.admin.command("dropUser", "clients_tester")
    except Exception:
        pass
    client.admin.command("createUser", "clients_tester", pwd="secret", roles=["root"])
    host, port = client.address
    try:
        with MongoClient(host, port, username="clients_tester", password="secret", authSource="admin", serverSelectionTimeoutMS=3000) as authed:
            authed.admin.command("ping")
            info = authed.admin.command("connectionStatus")["authInfo"]["authenticatedUsers"]
            expect_eq(info, [{"user": "clients_tester", "db": "admin"}], "authenticated users")
    finally:
        client.admin.command("dropUser", "clients_tester")


# ----------------------------------------------------------------------------------------------
# Runner
# ----------------------------------------------------------------------------------------------


def find_executable() -> str:
    if exe := os.environ.get("LOCALMONGO_EXE"):
        return exe
    name = "localmongo.exe" if os.name == "nt" else "localmongo"
    for parent in Path(__file__).resolve().parents:
        candidates = [parent / "target" / p / name for p in ("debug", "release")]
        found = [c for c in candidates if c.exists()]
        if found:
            return str(max(found, key=lambda c: c.stat().st_mtime))  # the most recent build
    raise SystemExit("localmongo executable not found: run `cargo build` or set LOCALMONGO_EXE")


DEFAULT_URI = "mongodb://127.0.0.1:27017/"


def ensure_running(uri: str, may_start: bool) -> MongoClient:
    """Connects to the server, starting the persistent `default` instance first if it is down."""
    client = MongoClient(uri, serverSelectionTimeoutMS=500)
    try:
        client.admin.command("ping")
        return client
    except ServerSelectionTimeoutError:
        if not may_start:
            raise SystemExit(f"nothing is listening at {uri}") from None
    exe = find_executable()
    print(f"nothing on {uri}: starting the default instance ({exe} start)")
    subprocess.run([exe, "start"], check=True)
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")
    return client


def describe_server(client: MongoClient) -> str:
    engine = client.admin.command("serverStatus").get("storageEngine", {})
    if engine.get("name") != "localmongo":
        return "NOT LocalMongo"
    return "LocalMongo, persistent" if engine.get("persistent") else "LocalMongo, in-memory"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--uri", default=os.environ.get("MONGODB_URI"), help=f"server to use (default: {DEFAULT_URI}, started if down)")
    ap.add_argument("--json", help="write the results to this file")
    ap.add_argument("--only", help="run only checks whose name contains this text")
    args = ap.parse_args()

    uri = args.uri or DEFAULT_URI
    client = ensure_running(uri, may_start=args.uri is None)
    print(f"PyMongo {pymongo.version} -> {uri} ({describe_server(client)})\n")
    results = []
    try:
        client.drop_database(DB_NAME)
        for name, gap, fn in CHECKS:
            if args.only and args.only not in name:
                continue
            db = client[DB_NAME]
            started = time.perf_counter()
            try:
                fn(db, client)
                status, detail = ("NOW WORKS", gap) if gap else ("PASS", "")
            except Exception as e:  # noqa: BLE001 - every failure is reported, not raised
                status = "MISSING" if gap else "FAIL"
                detail = f"{type(e).__name__}: {first_line(e)}"
                if not gap and os.environ.get("VERBOSE"):
                    traceback.print_exc()
            ms = (time.perf_counter() - started) * 1000
            results.append({"name": name, "status": status, "detail": detail, "gap": gap, "ms": round(ms, 1)})
            print(f"  {status:<9} {name:<28} {detail}")
            client.drop_database(DB_NAME)
    finally:
        client.drop_database(DB_NAME)  # leave nothing behind; the instance itself keeps running
        client.close()

    print_summary(results)
    if args.json:
        Path(args.json).write_text(json.dumps({"client": f"python (pymongo {pymongo.version})", "results": results}, indent=2))
    return 1 if any(r["status"] == "FAIL" for r in results) else 0


def first_line(e: Exception) -> str:
    text = str(e).strip().splitlines()[0] if str(e).strip() else ""
    text = re.sub(r", full error: .*", "", text)
    return text[:160]


def print_summary(results: list[dict]) -> None:
    counts = {s: sum(r["status"] == s for r in results) for s in ("PASS", "FAIL", "MISSING", "NOW WORKS")}
    print("\n" + "  ".join(f"{k}: {v}" for k, v in counts.items()))
    if counts["FAIL"]:
        print("FAIL = a supported feature is broken (regression).")
    if counts["NOW WORKS"]:
        print("NOW WORKS = a known gap passes: move it to the core checks.")


if __name__ == "__main__":
    sys.exit(main())
