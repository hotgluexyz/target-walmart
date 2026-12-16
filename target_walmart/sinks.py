"""Walmart item feed sink."""

from __future__ import annotations

import time
from collections import Counter
from datetime import datetime, timezone
from urllib.parse import quote

from hotglue_etl_exceptions import InvalidPayloadError

from target_walmart.client import WalmartBatchSink, WalmartNotFoundError

ITEM_FEEDS = ("MP_ITEM", "MP_MAINTENANCE")
FEED_TYPES = (*ITEM_FEEDS, "RETIRE_ITEM")
DEFAULT_SPEC_VERSION = "5.0.20260829-12_49_39-api"
FINAL_FEED_STATUSES = ("PROCESSED", "ERROR")
DETAILS_PAGE_SIZE = 50


def clean(value):
    """Drop None, empty strings, and empty containers so updates send only populated fields."""
    if isinstance(value, dict):
        cleaned = {k: clean(v) for k, v in value.items()}
        return {k: v for k, v in cleaned.items() if v not in (None, "", [], {})}
    if isinstance(value, list):
        return [v for v in (clean(v) for v in value) if v not in (None, "", [], {})]
    return value


def ingestion_error_text(item: dict) -> str:
    """Flatten Walmart's item-level ingestion errors into one message."""
    errors = (item.get("ingestionErrors") or {}).get("ingestionError") or []
    parts = [
        ": ".join(str(p) for p in (e.get("field"), e.get("description")) if p) or str(e.get("code"))
        for e in errors
    ]
    return "; ".join(parts) or f"Walmart ingestion status {item.get('ingestionStatus')}"


class ProductsSink(WalmartBatchSink):
    """Create, update, or retire Walmart items through bulk feeds.

    Record shape::

        {
            "sku": "SKU-1",
            "productType": "Beds",            # key under Visible
            "feedType": "MP_ITEM",            # optional: MP_ITEM, MP_MAINTENANCE, RETIRE_ITEM
            "orderable": {...},               # Orderable fields (sku is filled in)
            "visible": {...},                 # Visible fields for productType
            "externalId": "plytix-id"
        }

    Without ``feedType`` the sink looks the SKU up: existing SKUs go out as
    ``MP_MAINTENANCE`` (partial update), new SKUs as ``MP_ITEM``. Empty values are
    dropped, so an update only touches fields the record actually carries.
    """

    name = "Products"
    endpoint = "/v3/feeds"

    @property
    def max_size(self) -> int:
        return int(
            self.config.get("max_items_per_feed") or (50 if self.config.get("is_sandbox") else 1000)
        )

    def sku_exists(self, sku: str) -> bool:
        """Unknown SKUs come back as 200 with an empty ItemResponse (sandbox) or as 404."""
        path = f"/v3/items/{quote(sku, safe='')}"
        try:
            response = self.request_api("GET", path, params={"productIdType": "SKU"})
        except WalmartNotFoundError:
            return False
        return bool(response.json().get("ItemResponse"))

    def process_batch_record(self, record: dict, index: int) -> dict:
        sku = str(record.get("sku") or "").strip()
        if not sku:
            raise InvalidPayloadError("Walmart Products record is missing 'sku'")

        feed_type = record.get("feedType")
        if feed_type and feed_type not in FEED_TYPES:
            raise InvalidPayloadError(
                f"Unsupported feedType '{feed_type}'; use one of {FEED_TYPES}"
            )
        # The ETL reports values that break Walmart's spec; send nothing for those records.
        if feed_type != "RETIRE_ITEM" and record.get("validationErrors"):
            raise InvalidPayloadError("; ".join(record["validationErrors"]))
        if not feed_type:
            feed_type = "MP_MAINTENANCE" if self.sku_exists(sku) else "MP_ITEM"
        # Missing required attributes only block creating the item; updates are partial.
        if feed_type == "MP_ITEM" and record.get("createErrors"):
            raise InvalidPayloadError("; ".join(record["createErrors"]))

        item = {"sku": sku}
        if feed_type in ITEM_FEEDS:
            product_type = record.get("productType")
            if not product_type:
                raise InvalidPayloadError(f"SKU {sku} is missing 'productType'")
            orderable = clean(record.get("orderable") or {})
            orderable["sku"] = sku
            item = {
                "Orderable": orderable,
                "Visible": {product_type: clean(record.get("visible") or {})},
            }

        external_id = record.get(self._target.EXTERNAL_ID_KEY) or record.get("externalid")
        return {"sku": sku, "feedType": feed_type, "item": item, "externalId": external_id}

    def feed_body(self, feed_type: str, items: list[dict]) -> dict:
        if feed_type == "RETIRE_ITEM":
            feed_date = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
            return {
                "RetireItemHeader": {"version": "1.0", "feedDate": feed_date},
                "RetireItem": items,
            }
        header = {
            "businessUnit": "WALMART_US",
            "locale": "en",
            "version": self.config.get("spec_version") or DEFAULT_SPEC_VERSION,
        }
        return {"MPItemFeedHeader": header, "MPItem": items}

    def make_batch_request(self, records: list[dict]) -> list[dict]:
        """Submit one feed per feed type; return the submitted groups with their feed IDs."""
        groups = []
        for feed_type in FEED_TYPES:
            group = [r for r in records if r["feedType"] == feed_type]
            if not group:
                continue
            body = self.feed_body(feed_type, [r["item"] for r in group])
            try:
                response = self.request_api(
                    "POST", params={"feedType": feed_type}, request_data=body
                )
                feed_id = response.json()["feedId"]
                self.logger.info(
                    "Submitted %s feed %s with %d items", feed_type, feed_id, len(group)
                )
                groups.append({"feedType": feed_type, "feedId": feed_id, "records": group})
            except Exception as error:
                self.logger.exception("Submitting %s feed failed", feed_type)
                groups.append({"feedType": feed_type, "error": str(error), "records": group})
        return groups

    def wait_for_feed(self, feed_id: str) -> dict:
        """Poll feed status until Walmart finishes it, then collect every item detail page."""
        path = f"{self.endpoint}/{quote(feed_id, safe='')}"
        interval = int(self.config.get("feed_poll_interval_seconds", 30))
        deadline = time.monotonic() + int(self.config.get("feed_poll_timeout_seconds", 3600))
        while True:
            status = self.request_api("GET", path).json()
            if status.get("feedStatus") in FINAL_FEED_STATUSES or time.monotonic() >= deadline:
                break
            time.sleep(interval)

        # Keep pages already read if a later one fails (request_api has already retried it),
        # so known per-SKU results still reach the state.
        items, offset = [], 0
        try:
            while True:
                params = {"includeDetails": "true", "offset": offset, "limit": DETAILS_PAGE_SIZE}
                page = self.request_api("GET", path, params=params).json()
                status["feedStatus"] = page.get("feedStatus", status.get("feedStatus"))
                page_items = (page.get("itemDetails") or {}).get("itemIngestionStatus") or []
                items.extend(page_items)
                offset += DETAILS_PAGE_SIZE
                if len(page_items) < DETAILS_PAGE_SIZE or offset >= int(
                    page.get("itemsReceived") or 0
                ):
                    break
        except Exception as error:
            self.logger.exception("Reading feed %s details failed at offset %d", feed_id, offset)
            status["error"] = str(error)
        status["items"] = items
        return status

    def handle_batch_response(self, groups: list[dict]) -> dict:
        states = []
        for group in groups:
            feed_error = group.get("error")
            items_by_sku, items_by_index = {}, {}
            if not feed_error:
                try:
                    status = self.wait_for_feed(group["feedId"])
                except Exception as error:
                    self.logger.exception("Reading feed %s status failed", group["feedId"])
                    status = {"feedStatus": None, "items": [], "error": str(error)}
                items_by_sku = {str(i.get("sku")): i for i in status["items"]}
                # ``index`` is the entry's position in the submitted feed, so a SKU that
                # appears twice still gets each entry's own result.
                items_by_index = {
                    i["index"]: i for i in status["items"] if isinstance(i.get("index"), int)
                }
                if status.get("error"):
                    feed_error = f"Could not read feed {group['feedId']} status: {status['error']}"
                elif status.get("feedStatus") not in FINAL_FEED_STATUSES:
                    feed_error = (
                        f"Feed {group['feedId']} still {status.get('feedStatus')} after timeout"
                    )
                elif not items_by_sku:
                    feed_error = (
                        f"Feed {group['feedId']} ended {status.get('feedStatus')} with "
                        f"{status.get('itemsReceived', 0)} items received"
                    )

            # A SKU's own ingestion result wins; feed-level errors only explain missing SKUs.
            sku_counts = Counter(r["sku"] for r in group["records"])
            for position, record in enumerate(group["records"]):
                state = {"id": record["sku"], "externalId": record["externalId"]}
                item = items_by_index.get(position)
                if item is not None and str(item.get("sku")) != record["sku"]:
                    item = None
                # Fall back to the SKU only when it names a single record in this feed.
                if item is None and sku_counts[record["sku"]] == 1:
                    item = items_by_sku.get(record["sku"])
                if item is None:
                    error = feed_error or f"SKU missing from feed {group['feedId']} status"
                    state.update(success=False, error=error)
                elif item.get("ingestionStatus") != "SUCCESS":
                    state.update(success=False, error=ingestion_error_text(item))
                else:
                    state["success"] = True
                    if group["feedType"] != "MP_ITEM":
                        state["is_updated"] = True
                if group.get("feedId"):
                    state["customData"] = {"feedId": group["feedId"], "feedType": group["feedType"]}
                states.append({k: v for k, v in state.items() if v is not None})
        return {"state_updates": states}
