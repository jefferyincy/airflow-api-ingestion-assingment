"""Unit tests for transform_posts, the step most likely to break when the API
changes."""

from ingestion.transform import transform_posts


def test_maps_api_fields_to_database_columns():
    raw = [{"userId": 1, "id": 10, "title": " Hello ", "body": " World "}]

    result = transform_posts(raw)

    assert result == [
        {"post_id": 10, "user_id": 1, "title": "Hello", "body": "World"}
    ]


def test_skips_records_missing_required_fields():
    raw = [
        {"userId": 1, "id": 1, "title": "ok", "body": "ok"},
        {"userId": 1, "id": 2, "title": "no body field"},
        "not even a dict",
    ]

    result = transform_posts(raw)

    assert len(result) == 1
    assert result[0]["post_id"] == 1


def test_skips_records_with_non_numeric_ids():
    raw = [{"userId": "abc", "id": 5, "title": "t", "body": "b"}]

    assert transform_posts(raw) == []


def test_duplicate_ids_are_deduplicated_last_one_wins():
    raw = [
        {"userId": 1, "id": 7, "title": "first", "body": "b"},
        {"userId": 1, "id": 7, "title": "second", "body": "b"},
    ]

    result = transform_posts(raw)

    assert len(result) == 1
    assert result[0]["title"] == "second"


def test_empty_input_returns_empty_list():
    assert transform_posts([]) == []
