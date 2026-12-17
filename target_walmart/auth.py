"""OAuth for Walmart Marketplace (solution provider refresh-token flow)."""

from __future__ import annotations

import json
import uuid

import requests
from hotglue_etl_exceptions import InvalidCredentialsError
from hotglue_singer_sdk.helpers._util import utc_now
from hotglue_singer_sdk.target_sdk.auth import OAuthAuthenticator

PRODUCTION_URL = "https://marketplace.walmartapis.com"
SANDBOX_URL = "https://sandbox.walmartapis.com"
TOKEN_PATH = "/v3/token"
SERVICE_NAME = "Walmart Marketplace"


def base_url_for_config(config: dict) -> str:
    """Return the Marketplace API host for this config."""
    return SANDBOX_URL if config.get("is_sandbox") else PRODUCTION_URL


def service_headers() -> dict:
    """Headers Walmart expects on every call; the gateway rejects requests without WM_SVC.NAME."""
    return {
        "WM_SVC.NAME": SERVICE_NAME,
        "WM_QOS.CORRELATION_ID": str(uuid.uuid4()),
        "Accept": "application/json",
    }


class WalmartAuthenticator(OAuthAuthenticator):
    """Refresh 15-minute access tokens with the seller's refresh token.

    The token call uses HTTP Basic (client_id:client_secret) and the seller ID in
    ``WM_PARTNER.ID``; without it Walmart answers "Incorrect Authorization header".
    Marketplace calls carry the token in ``WM_SEC.ACCESS_TOKEN``, not ``Authorization``.
    """

    def __init__(self, target, state=None, auth_endpoint: str | None = None) -> None:
        """Bind to the target config; the token URL follows ``is_sandbox``."""
        endpoint = base_url_for_config(target._config) + TOKEN_PATH
        super().__init__(target, state if state is not None else {}, auth_endpoint=endpoint)

    @property
    def auth_headers(self) -> dict:
        """Return the Walmart access-token header, refreshing when near expiry."""
        if not self.is_token_valid():
            self.update_access_token()
        return {"WM_SEC.ACCESS_TOKEN": self._config["access_token"]}

    @property
    def oauth_request_body(self) -> dict:
        """Form body for the refresh-token grant (client credentials go in Basic auth)."""
        return {"grant_type": "refresh_token", "refresh_token": self._config["refresh_token"]}

    def _update_access_token_locally(self) -> None:
        partner_id = self._config.get("partner_id") or self._config.get("sellerId")
        if not partner_id:
            raise InvalidCredentialsError("Walmart config needs partner_id or sellerId")

        request_time = utc_now()
        headers = {
            **service_headers(),
            "Content-Type": "application/x-www-form-urlencoded",
            "WM_PARTNER.ID": str(partner_id),
        }
        response = requests.post(
            self._auth_endpoint,
            data=self.oauth_request_body,
            headers=headers,
            auth=(self._config["client_id"], self._config["client_secret"]),
            timeout=300,
        )
        if not response.ok:
            self.state.update({"auth_error_response": response.text})
            raise InvalidCredentialsError(
                f"Walmart token refresh failed ({response.status_code}): {response.text}"
            )

        token = response.json()
        self.access_token = token["access_token"]
        self.expires_in = int(request_time.timestamp()) + int(token.get("expires_in", 900))
        self.last_refreshed = request_time
        self._config["access_token"] = self.access_token
        self._config["expires_in"] = self.expires_in
        if token.get("refresh_token"):
            self._config["refresh_token"] = token["refresh_token"]

        if self._config_file_path:
            with open(self._config_file_path, "w") as outfile:
                json.dump(self._config, outfile, indent=4)
