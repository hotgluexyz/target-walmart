"""HTTP base sink for Walmart Marketplace."""

from __future__ import annotations

from typing import Any

from hotglue_singer_sdk.exceptions import FatalAPIError
from hotglue_singer_sdk.target_sdk.client import HotglueBatchSink

from target_walmart.auth import WalmartAuthenticator, base_url_for_config, service_headers


class WalmartNotFoundError(FatalAPIError):
    """Walmart answered 404."""


class WalmartBatchSink(HotglueBatchSink):
    """Shared auth, host, and headers for Walmart batch sinks."""

    _authenticator: WalmartAuthenticator | None = None

    @property
    def base_url(self) -> str:
        return base_url_for_config(self.config)

    @property
    def authenticator(self) -> WalmartAuthenticator:
        # One authenticator per sink so the 15-minute token is reused across calls.
        if self._authenticator is None:
            self._authenticator = WalmartAuthenticator(self._target)
        return self._authenticator

    @property
    def default_headers(self) -> dict[str, Any]:
        # Build a fresh dict per request: the SDK's class-level http_headers is shared.
        return {**service_headers(), **self.authenticator.auth_headers}

    def validate_response(self, response) -> None:
        if response.status_code == 404:
            raise WalmartNotFoundError(response.text)
        super().validate_response(response)
