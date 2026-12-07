"""Example tests: each one gets its own empty database on a throwaway LocalMongo server."""

import pytest
from pymongo.errors import DuplicateKeyError


def test_seed_data_is_loaded(db, seed):
    seed("shop")
    office = list(db.products.find({"Category": "office"}).sort("Price", 1))
    assert [p["Name"] for p in office] == ["Notebook", "Office Chair"]


def test_insert_and_find(db):
    db.orders.insert_many([{"customer": "Ana", "total": 10}, {"customer": "Bob", "total": 25}])
    big = db.orders.find_one({"total": {"$gt": 20}})
    assert big["customer"] == "Bob"
    assert db.orders.count_documents({}) == 2


def test_update_operators(db):
    db.counters.insert_one({"_id": "visits", "n": 1, "tags": ["a"]})
    db.counters.update_one({"_id": "visits"}, {"$inc": {"n": 4}, "$addToSet": {"tags": "b"}})
    assert db.counters.find_one({"_id": "visits"}) == {"_id": "visits", "n": 5, "tags": ["a", "b"]}


def test_unique_index_raises_duplicate_key(db):
    db.users.create_index("email", unique=True)
    db.users.insert_one({"email": "a@x.io"})
    with pytest.raises(DuplicateKeyError):
        db.users.insert_one({"email": "a@x.io"})


def test_aggregation(db):
    db.sales.insert_many([{"item": "a", "qty": 2}, {"item": "b", "qty": 1}, {"item": "a", "qty": 3}])
    out = list(db.sales.aggregate([{"$group": {"_id": "$item", "qty": {"$sum": "$qty"}}}, {"$sort": {"_id": 1}}]))
    assert out == [{"_id": "a", "qty": 5}, {"_id": "b", "qty": 1}]


@pytest.mark.parametrize("attempt", range(5))
def test_every_test_starts_with_an_empty_database(db, attempt):
    # All five run against the same server and use the same collection name, yet each one sees
    # only its own document, because each has its own database.
    assert db.shared_name.count_documents({}) == 0
    db.shared_name.insert_one({"attempt": attempt})
    assert db.shared_name.count_documents({}) == 1


def test_runs_on_a_throwaway_server_not_the_development_instance(localmongo):
    engine = localmongo.admin.command("serverStatus")["storageEngine"]
    assert engine == {"name": "localmongo", "persistent": False}
    assert localmongo.address[1] != 27017
