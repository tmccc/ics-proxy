"""Configure one authenticated management connection on the same host as Home Assistant."""

from __future__ import annotations

import re
from typing import Any

import voluptuous as vol
from homeassistant.config_entries import ConfigFlow, ConfigFlowResult
from homeassistant.helpers import selector
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from .api import ProxyClient, ProxyError
from .coordinator import DOMAIN

SCHEMA = vol.Schema(
    {
        vol.Required("port", default=18779): vol.All(vol.Coerce(int), vol.Range(min=1024, max=65535)),
        vol.Required("token"): selector.TextSelector(
            selector.TextSelectorConfig(type=selector.TextSelectorType.PASSWORD)
        ),
    }
)


class ProxyConfigFlow(ConfigFlow, domain=DOMAIN):
    """Connection validation is read-only and cannot change the charger's current mode."""

    VERSION = 1

    # Test the new settings with one authenticated status read.
    async def _connection_error(self, user_input: dict[str, Any]) -> str | None:
        token = user_input.get("token")
        if not isinstance(token, str) or not re.fullmatch(r"[a-f0-9]{64}", token):
            return "invalid_auth"
        try:
            client = ProxyClient(async_get_clientsession(self.hass), user_input["port"], token)
            await client.request("status")
        except KeyError, ProxyError:
            return "cannot_connect"
        return None

    # Register a stable single local-device identity after validation.
    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        errors = {}
        if user_input is not None:
            if error := await self._connection_error(user_input):
                errors["base"] = error
            else:
                await self.async_set_unique_id("local_managed_proxy")
                self._abort_if_unique_id_configured()
                return self.async_create_entry(title="iCS local proxy", data=user_input)
        return self.async_show_form(step_id="user", data_schema=SCHEMA, errors=errors)

    # Programmatic installation follows the same authenticated, read-only validation as the user form.
    async def async_step_import(self, user_input: dict[str, Any]) -> ConfigFlowResult:
        return await self.async_step_user(user_input)

    # Rotate the local connection settings while retaining the entry and its entities.
    async def async_step_reconfigure(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        entry = self._get_reconfigure_entry()
        errors = {}
        if user_input is not None:
            if error := await self._connection_error(user_input):
                errors["base"] = error
            else:
                return self.async_update_reload_and_abort(
                    entry, data_updates={"port": user_input["port"], "token": user_input["token"]}
                )
        schema = self.add_suggested_values_to_schema(SCHEMA, {"port": entry.data["port"]})
        return self.async_show_form(step_id="reconfigure", data_schema=schema, errors=errors)
