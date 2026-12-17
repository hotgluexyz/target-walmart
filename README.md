# target-walmart

`target-walmart` is a Singer target for [Walmart Marketplace](https://developer.walmart.com/us-marketplace/), built with the [Hotglue Singer SDK](https://github.com/hotgluexyz/HotglueSingerSDK). It creates, updates, and retires items through Walmart's bulk item feeds and reports the result for each SKU in the target state.

## Configuration

| Field | Required | Description |
|---|---|---|
| `client_id` | Yes | Solution provider app client ID |
| `client_secret` | Yes | Solution provider app client secret |
| `refresh_token` | Yes | Seller refresh token from the OAuth authorization code exchange (valid one year) |
| `partner_id` or `sellerId` | Yes, one of them | Seller ID. Walmart requires it as `WM_PARTNER.ID` on token calls. Hotglue's OAuth flow saves it as `sellerId` from the callback; `partner_id` wins when both are set. |
| `is_sandbox` | No | Use `sandbox.walmartapis.com` instead of `marketplace.walmartapis.com` |
| `spec_version` | No | Item spec version for `MP_ITEM` / `MP_MAINTENANCE` (default `5.0.20260829-12_49_39-api`) |
| `max_items_per_feed` | No | Items per feed. Default 1000, or 50 in sandbox (Walmart's sandbox limit). |
| `feed_poll_interval_seconds` | No | Seconds between feed status checks (default 30) |
| `feed_poll_timeout_seconds` | No | How long to wait for a feed to finish (default 3600) |

Hotglue fills in `access_token` and `expires_in` after refreshing.

## Authentication

Access tokens last 15 minutes. The target refreshes them through Hotglue's access token API, or locally with `POST /v3/token` (`grant_type=refresh_token`), sending:

- `Authorization: Basic base64(client_id:client_secret)`
- `WM_PARTNER.ID: <partner_id>`. Without it, Walmart answers "Incorrect Authorization header".
- `WM_SVC.NAME: Walmart Marketplace` and a fresh `WM_QOS.CORRELATION_ID`

API calls send the token in `WM_SEC.ACCESS_TOKEN`, not in `Authorization`.

## Products stream

```json
{
  "sku": "SKU-1",
  "productType": "Beds",
  "feedType": "MP_ITEM",
  "orderable": {"productIdentifiers": {"productIdType": "GTIN", "productId": "00012345678905"}, "price": 149.99},
  "visible": {"productName": "Oak Bed", "brand": "Acme", "mainImageUrl": "https://..."},
  "externalId": "plytix-product-id"
}
```

- `orderable` and `visible` follow Walmart's item spec. The target places them under `Orderable` and `Visible.<productType>`, and copies `sku` into `Orderable`.
- `feedType` is optional and accepts `MP_ITEM` (create), `MP_MAINTENANCE` (partial update), or `RETIRE_ITEM`. Without it, the target looks up the SKU: an existing SKU goes out as `MP_MAINTENANCE` and a new SKU as `MP_ITEM`. Retirement happens only when a record asks for it.
- Empty values (`null`, `""`, empty lists and objects) are dropped, so an update only touches the fields the record carries.
- `validationErrors` and `createErrors` (lists of strings, optional) let the ETL stop a record before it reaches Walmart. Any `validationErrors` fail an `MP_ITEM` or `MP_MAINTENANCE` record; `createErrors` (usually missing required attributes) fail it only when it would be created with `MP_ITEM`.

Each batch submits one feed per feed type to `POST /v3/feeds`, polls `GET /v3/feeds/{feedId}` until Walmart marks it `PROCESSED` or `ERROR`, and reads every page of item details. Each record's state gets the SKU as `id`, plus the `feedId` and `feedType` in `customData`. A record fails when:

- its item ingestion status is not `SUCCESS`, with Walmart's field errors as the message
- its SKU is missing from the feed details
- the whole feed fails, is still processing when the poll timeout runs out, or its details can't be read, and Walmart reported no result for that SKU

A SKU with a result from Walmart keeps that result even when the feed as a whole errors or times out, so items Walmart accepted are not retried. Results are matched to records by their position in the feed, so a SKU sent twice gets each entry's own result.

Walmart throttles item feeds (6 `MP_ITEM` feeds per hour and 25 MB per file in production, 5 per hour and 50 SKUs per call in sandbox).

## Local run

```bash
uv venv --python 3.10 --seed .venv
uv pip install --python .venv/bin/python -e . pytest ruff
mkdir -p .secrets && cd .secrets   # put config.json here; .secrets/ is git-ignored
../.venv/bin/target-walmart --config config.json < ../sample_payload/products.singer > target-state.json
cd ..
```

Walmart's sandbox returns canned data: item feeds come back `ERROR` with 0 items received, even for Walmart's own sample payloads. Use the sandbox to check authentication, feed submission, and status polling, and a live test seller account to check item acceptance.

## Development

```bash
.venv/bin/pytest
tox -e lint
```
