"""Tests for Walmart feed building and feed-status mapping."""

from __future__ import annotations

from typing import Any

import pytest
from hotglue_etl_exceptions import InvalidPayloadError

from target_walmart.sinks import ProductsSink
from target_walmart.target import TargetWalmart

SAMPLE_CONFIG: dict[str, Any] = {
    "client_id": "id",
    "client_secret": "secret",
    "refresh_token": "refresh",
    "partner_id": "123",
    "is_sandbox": True,
    "feed_poll_interval_seconds": 0,
}


class FakeResponse:
    def __init__(self, body: dict) -> None:
        self.body = body

    def json(self) -> dict:
        return self.body


@pytest.fixture
def sink() -> ProductsSink:
    target = TargetWalmart(config=SAMPLE_CONFIG)
    return ProductsSink(target, "Products", {"properties": {}}, ["sku"])


def record(sku: str, feed_type: str, external_id: str) -> dict:
    return {"sku": sku, "feedType": feed_type, "item": {"sku": sku}, "externalId": external_id}


def test_item_record_drops_empty_values_and_sets_sku(sink: ProductsSink) -> None:
    built = sink.process_batch_record(
        {
            "sku": "A1",
            "feedType": "MP_MAINTENANCE",
            "productType": "Beds",
            "externalId": "src-1",
            "orderable": {"price": 10, "brand": None},
            "visible": {
                "color": "",
                "size": {"measure": None, "unit": ""},
                "material": ["Oak", ""],
            },
        },
        0,
    )
    assert built == {
        "sku": "A1",
        "feedType": "MP_MAINTENANCE",
        "externalId": "src-1",
        "item": {
            "Orderable": {"price": 10, "sku": "A1"},
            "Visible": {"Beds": {"material": ["Oak"]}},
        },
    }


def test_feed_results_map_to_each_sku(sink: ProductsSink, monkeypatch) -> None:
    statuses = {
        "CREATE": {
            "feedStatus": "PROCESSED",
            "items": [
                {
                    "sku": "B2",
                    "ingestionStatus": "DATA_ERROR",
                    "ingestionErrors": {
                        "ingestionError": [
                            {
                                "code": "ERR_EXT_DATA_0101",
                                "field": "productName",
                                "description": "is required",
                            },
                        ]
                    },
                },
                {"sku": "A1", "ingestionStatus": "SUCCESS"},
            ],
        },
        "UPDATE": {
            "feedStatus": "PROCESSED",
            "items": [{"sku": "C3", "ingestionStatus": "SUCCESS"}],
        },
        "BROKEN": {"feedStatus": "ERROR", "itemsReceived": 0, "items": []},
    }
    monkeypatch.setattr(sink, "wait_for_feed", lambda feed_id: statuses[feed_id])

    groups = [
        {
            "feedType": "MP_ITEM",
            "feedId": "CREATE",
            "records": [
                record("A1", "MP_ITEM", "src-a"),
                record("B2", "MP_ITEM", "src-b"),
                record("Z9", "MP_ITEM", "src-z"),
            ],
        },
        {
            "feedType": "MP_MAINTENANCE",
            "feedId": "UPDATE",
            "records": [record("C3", "MP_MAINTENANCE", "src-c")],
        },
        {"feedType": "MP_ITEM", "feedId": "BROKEN", "records": [record("D4", "MP_ITEM", "src-d")]},
        {
            "feedType": "RETIRE_ITEM",
            "error": "429 throttled",
            "records": [record("E5", "RETIRE_ITEM", "src-e")],
        },
    ]
    states = {s["externalId"]: s for s in sink.handle_batch_response(groups)["state_updates"]}

    assert states["src-a"]["success"] is True
    assert "is_updated" not in states["src-a"]
    assert states["src-b"] == {
        "id": "B2",
        "externalId": "src-b",
        "success": False,
        "error": "productName: is required",
        "customData": {"feedId": "CREATE", "feedType": "MP_ITEM"},
    }
    assert states["src-z"]["success"] is False
    assert "missing from feed CREATE" in states["src-z"]["error"]
    assert states["src-c"]["success"] is True
    assert states["src-c"]["is_updated"] is True
    assert states["src-d"]["success"] is False
    assert "0 items received" in states["src-d"]["error"]
    assert states["src-e"] == {
        "id": "E5",
        "externalId": "src-e",
        "success": False,
        "error": "429 throttled",
    }


def test_wait_for_feed_reads_every_detail_page(sink: ProductsSink, monkeypatch) -> None:
    items = [{"sku": f"S{i}", "ingestionStatus": "SUCCESS"} for i in range(120)]
    calls = []

    def fake_request(method, endpoint=None, params=None, **_kwargs):
        calls.append(params)
        if not params:
            status = "INPROGRESS" if len(calls) == 1 else "PROCESSED"
            return FakeResponse({"feedStatus": status})
        page = items[params["offset"] : params["offset"] + params["limit"]]
        return FakeResponse(
            {
                "feedStatus": "PROCESSED",
                "itemsReceived": 120,
                "itemDetails": {"itemIngestionStatus": page},
            }
        )

    monkeypatch.setattr(sink, "request_api", fake_request)
    status = sink.wait_for_feed("F@1")

    assert status["feedStatus"] == "PROCESSED"
    assert [i["sku"] for i in status["items"]] == [i["sku"] for i in items]
    assert [c["offset"] for c in calls if c] == [0, 50, 100]


def test_known_results_survive_a_failed_detail_page(sink: ProductsSink, monkeypatch) -> None:
    first_page = [{"sku": f"S{i}", "ingestionStatus": "SUCCESS"} for i in range(50)]

    def fake_request(method, endpoint=None, params=None, **_kwargs):
        if not params:
            return FakeResponse({"feedStatus": "PROCESSED"})
        if params["offset"] == 0:
            return FakeResponse(
                {
                    "feedStatus": "PROCESSED",
                    "itemsReceived": 60,
                    "itemDetails": {"itemIngestionStatus": first_page},
                }
            )
        raise RuntimeError("520 Server Error")

    monkeypatch.setattr(sink, "request_api", fake_request)
    groups = [
        {
            "feedType": "MP_ITEM",
            "feedId": "F",
            "records": [
                record("S0", "MP_ITEM", "src-known"),
                record("S55", "MP_ITEM", "src-unread"),
            ],
        }
    ]
    states = {s["externalId"]: s for s in sink.handle_batch_response(groups)["state_updates"]}

    assert states["src-known"]["success"] is True
    assert states["src-unread"]["success"] is False
    assert "520 Server Error" in states["src-unread"]["error"]


def test_item_result_wins_over_feed_timeout(sink: ProductsSink, monkeypatch) -> None:
    status = {"feedStatus": "INPROGRESS", "items": [{"sku": "A1", "ingestionStatus": "SUCCESS"}]}
    monkeypatch.setattr(sink, "wait_for_feed", lambda _feed_id: status)
    groups = [
        {
            "feedType": "MP_ITEM",
            "feedId": "F",
            "records": [
                record("A1", "MP_ITEM", "src-a"),
                record("B2", "MP_ITEM", "src-b"),
            ],
        }
    ]
    states = {s["externalId"]: s for s in sink.handle_batch_response(groups)["state_updates"]}

    assert states["src-a"]["success"] is True
    assert "still INPROGRESS" in states["src-b"]["error"]


def test_sku_lookup_treats_404_as_new(sink: ProductsSink, monkeypatch) -> None:
    class Response:
        status_code = 404
        text = '{"errors":[{"code":"CONTENT_NOT_FOUND.GMP_ITEM_QUERY_API"}]}'

    monkeypatch.setattr(sink, "_request", lambda *a, **k: sink.validate_response(Response()))
    built = sink.process_batch_record({"sku": "NEW", "productType": "Beds"}, 0)

    assert built["feedType"] == "MP_ITEM"


def test_repeated_sku_gets_each_entrys_result(sink: ProductsSink, monkeypatch) -> None:
    status = {
        "feedStatus": "PROCESSED",
        "items": [
            {
                "sku": "A1",
                "index": 1,
                "ingestionStatus": "DATA_ERROR",
                "ingestionErrors": {
                    "ingestionError": [{"field": "price", "description": "invalid"}]
                },
            },
            {"sku": "A1", "index": 0, "ingestionStatus": "SUCCESS"},
        ],
    }
    monkeypatch.setattr(sink, "wait_for_feed", lambda _feed_id: status)
    groups = [
        {
            "feedType": "MP_ITEM",
            "feedId": "F",
            "records": [
                record("A1", "MP_ITEM", "src-first"),
                record("A1", "MP_ITEM", "src-second"),
            ],
        }
    ]
    states = {s["externalId"]: s for s in sink.handle_batch_response(groups)["state_updates"]}

    assert states["src-first"]["success"] is True
    assert states["src-second"] == {
        "id": "A1",
        "externalId": "src-second",
        "success": False,
        "error": "price: invalid",
        "customData": {"feedId": "F", "feedType": "MP_ITEM"},
    }


def test_repeated_sku_without_its_own_result_is_not_marked_success(
    sink: ProductsSink, monkeypatch
) -> None:
    status = {
        "feedStatus": "PROCESSED",
        "items": [
            {"sku": "A1", "index": 0, "ingestionStatus": "SUCCESS"},
        ],
    }
    monkeypatch.setattr(sink, "wait_for_feed", lambda _feed_id: status)
    groups = [
        {
            "feedType": "MP_ITEM",
            "feedId": "F",
            "records": [
                record("A1", "MP_ITEM", "src-first"),
                record("A1", "MP_ITEM", "src-second"),
            ],
        }
    ]
    states = {s["externalId"]: s for s in sink.handle_batch_response(groups)["state_updates"]}

    assert states["src-first"]["success"] is True
    assert states["src-second"]["success"] is False


def test_etl_errors_block_records_before_any_request(sink: ProductsSink, monkeypatch) -> None:
    monkeypatch.setattr(sink, "sku_exists", lambda sku: sku == "OLD")
    base = {"productType": "Beds", "orderable": {"price": 5}}

    with pytest.raises(InvalidPayloadError, match="price: bad"):
        sink.process_batch_record({**base, "sku": "OLD", "validationErrors": ["price: bad"]}, 0)
    with pytest.raises(InvalidPayloadError, match="brand is required"):
        sink.process_batch_record({**base, "sku": "NEW", "createErrors": ["brand is required"]}, 0)

    update = sink.process_batch_record(
        {**base, "sku": "OLD", "createErrors": ["brand is required"]}, 0
    )
    assert update["feedType"] == "MP_MAINTENANCE"
    assert "createErrors" not in update["item"]["Orderable"]


def test_token_refresh_uses_seller_id_from_oauth_callback(monkeypatch) -> None:
    from target_walmart import auth

    config = {k: v for k, v in SAMPLE_CONFIG.items() if k != "partner_id"}
    target = TargetWalmart(config={**config, "sellerId": "10001"})
    sent = {}

    def fake_post(url, headers=None, **_kwargs):
        sent.update(headers)
        return type("Response", (), {"ok": True, "json": lambda self: {"access_token": "at"}})()

    monkeypatch.setattr(auth.requests, "post", fake_post)
    auth.WalmartAuthenticator(target).update_access_token()

    assert sent["WM_PARTNER.ID"] == "10001"
