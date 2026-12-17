"""Walmart target class."""

from __future__ import annotations

from hotglue_singer_sdk import typing as th
from hotglue_singer_sdk.helpers.capabilities import AlertingLevel
from hotglue_singer_sdk.target_sdk.target import TargetHotglue

from target_walmart.auth import PRODUCTION_URL, TOKEN_PATH, WalmartAuthenticator
from target_walmart.sinks import ProductsSink


class TargetWalmart(TargetHotglue):
    """Singer target for Walmart Marketplace item feeds."""

    name = "target-walmart"
    SINK_TYPES = [ProductsSink]  # noqa: RUF012
    alerting_level = AlertingLevel.ERROR

    config_jsonschema = th.PropertiesList(
        th.Property(
            "client_id", th.StringType, required=True, description="Solution provider app client ID"
        ),
        th.Property(
            "client_secret",
            th.StringType,
            required=True,
            description="Solution provider app client secret",
        ),
        th.Property(
            "refresh_token",
            th.StringType,
            required=True,
            description="Seller refresh token (valid one year)",
        ),
        th.Property(
            "partner_id",
            th.StringType,
            description="Walmart seller ID, sent as WM_PARTNER.ID. Defaults to sellerId",
        ),
        th.Property(
            "sellerId",
            th.StringType,
            description="Walmart seller ID that Hotglue saves from the OAuth callback",
        ),
        th.Property("is_sandbox", th.BooleanType, description="Use sandbox.walmartapis.com"),
        th.Property(
            "spec_version", th.StringType, description="MP_ITEM / MP_MAINTENANCE spec version"
        ),
        th.Property(
            "max_items_per_feed",
            th.IntegerType,
            description="Items per feed (default 1000, sandbox 50)",
        ),
        th.Property("feed_poll_interval_seconds", th.IntegerType, description="Default 30"),
        th.Property("feed_poll_timeout_seconds", th.IntegerType, description="Default 3600"),
        th.Property("access_token", th.StringType, description="Set by token refresh"),
        th.Property(
            "expires_in", th.IntegerType, description="Access token expiry (epoch seconds)"
        ),
    ).to_dict()

    @classmethod
    def access_token_support(cls, connector=None):
        """Let Hotglue refresh tokens; the authenticator picks sandbox vs production itself."""
        return WalmartAuthenticator, PRODUCTION_URL + TOKEN_PATH


if __name__ == "__main__":
    TargetWalmart.cli()
