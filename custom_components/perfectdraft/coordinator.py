"""DataUpdateCoordinator for PerfectDraft."""
from __future__ import annotations

import asyncio
from datetime import timedelta
import logging
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers.update_coordinator import (
    DataUpdateCoordinator,
    UpdateFailed,
)

from .api import PerfectDraftApiClient
from .beer_data import PerfectDraftBeerData
from .const import (
    CONF_MACHINE_ID,
    CONF_SCAN_INTERVAL,
    DEFAULT_SCAN_INTERVAL,
    DOMAIN,
)
from .exceptions import (
    AuthenticationError,
    PerfectDraftApiError,
    PerfectDraftConnectionError,
)

_LOGGER = logging.getLogger(__name__)


class PerfectDraftDataUpdateCoordinator(DataUpdateCoordinator[dict[str, Any]]):
    """Single coordinator that polls the PerfectDraft API for all entities."""

    config_entry: ConfigEntry
    _shop_cache_task: asyncio.Task | None = None

    def __init__(
        self,
        hass: HomeAssistant,
        client: PerfectDraftApiClient,
        config_entry: ConfigEntry,
        beer_data: PerfectDraftBeerData,
    ) -> None:
        self._hass = hass
        self.client = client
        self.beer_data = beer_data
        self.command_lock = asyncio.Lock()
        self._pending: dict[str, tuple[Any, float]] = {}
        self._confirmation_task: asyncio.Task | None = None
        self._closed = False
        interval = config_entry.options.get(
            CONF_SCAN_INTERVAL, DEFAULT_SCAN_INTERVAL
        )
        super().__init__(
            hass,
            _LOGGER,
            name=DOMAIN,
            update_interval=timedelta(seconds=interval),
            config_entry=config_entry,
        )

    def command_accepted(self, updates: dict[str, Any]) -> None:
        """Publish accepted settings immediately, then reconcile with cloud state."""
        if self._closed:
            return
        deadline = asyncio.get_running_loop().time() + 30
        self._pending.update({key: (value, deadline) for key, value in updates.items()})
        self.async_set_updated_data(self._overlay_pending(self.data or {}, confirm=False))
        if self._confirmation_task is None or self._confirmation_task.done():
            self._confirmation_task = self._hass.async_create_task(self._confirm_commands())

    def _overlay_pending(self, data: dict[str, Any], *, confirm: bool) -> dict[str, Any]:
        """Keep pending values visible until confirmed or expired."""
        data = dict(data)
        now = asyncio.get_running_loop().time()
        for key, (value, deadline) in list(self._pending.items()):
            modern = key == "mode"
            if modern:
                settings = dict(data.get("_lager_settings") or {})
                current = dict(settings.get("current") or {})
            else:
                current = dict(data.get("setting") or {})
            if confirm and current.get(key) == value:
                self._pending.pop(key, None)
                _LOGGER.debug("Confirmed PerfectDraft setting %s", key)
                continue
            if confirm and now >= deadline:
                self._pending.pop(key, None)
                _LOGGER.warning("PerfectDraft setting %s accepted but not confirmed within 30 seconds", key)
                continue
            if modern:
                if data.get("_lager_status") != "ready":
                    continue
                current[key] = value
                settings["current"] = current
                data["_lager_settings"] = settings
            else:
                current[key] = value
                data["setting"] = current
        return data

    async def _confirm_commands(self) -> None:
        """Refresh in the background without blocking the service call."""
        try:
            while self._pending and not self._closed:
                await asyncio.sleep(2)
                await self.async_refresh()
                now = asyncio.get_running_loop().time()
                # Failed coordinator refreshes do not reach the overlay method.
                for key, (_, deadline) in list(self._pending.items()):
                    if now >= deadline:
                        self._pending.pop(key, None)
                        _LOGGER.warning("PerfectDraft setting %s confirmation unavailable", key)
        except asyncio.CancelledError:
            raise

    async def async_stop_confirmation(self) -> None:
        """Stop background confirmation when the integration unloads."""
        self._closed = True
        if self._confirmation_task is not None:
            self._confirmation_task.cancel()
            await asyncio.gather(self._confirmation_task, return_exceptions=True)
        self._pending.clear()

    def update_interval_from_options(self) -> None:
        """Re-read the polling interval from config entry options."""
        interval = self.config_entry.options.get(
            CONF_SCAN_INTERVAL, DEFAULT_SCAN_INTERVAL
        )
        self.update_interval = timedelta(seconds=interval)
        _LOGGER.debug("Polling interval updated to %s seconds", interval)

    async def _async_update_data(self) -> dict[str, Any]:
        async with self.command_lock:
            return await self._async_fetch_data()

    async def _async_fetch_data(self) -> dict[str, Any]:
        machine_id = self.config_entry.data.get(CONF_MACHINE_ID)

        try:
            profile = await self.client.get_user_profile()
            if not machine_id:
                machines = profile.get("perfectdraftMachines", [])
                if not machines:
                    raise UpdateFailed(
                        "No PerfectDraft machine found on this account"
                    )
                machine_id = str(machines[0].get("id", ""))

            details = await self.client.get_machine_details(machine_id)
            try:
                active_keg = await self.client.get_machine_active_keg(machine_id)
            except (PerfectDraftApiError, PerfectDraftConnectionError) as err:
                _LOGGER.debug("Active keg metadata unavailable: %s", err)
                active_keg = {}
            current_product_id = _product_id_from_keg(active_keg.get("kegActive") or {})
            self._schedule_shop_cache_update(
                _favorite_product_ids(profile),
                current_product_id,
            )
        except AuthenticationError as err:
            raise ConfigEntryAuthFailed(
                "Authentication failed — please re-authenticate"
            ) from err
        except (PerfectDraftApiError, PerfectDraftConnectionError) as err:
            raise UpdateFailed(str(err)) from err

        # Optional modern API: failure must not break legacy monitoring.
        details["_lager_status"] = "missing_device_id"
        device_id = details.get("deviceId")
        if device_id:
            try:
                async with self.client.lager_lock:
                    modern = await self.client.get_lager_settings(str(device_id))
                current = modern.get("current")
                if isinstance(current, dict) and current.get("mode") in {"Cooling", "Boost", "PowerSaving", "Standby"}:
                    details["_lager_settings"] = modern
                    details["_lager_status"] = "ready"
                else:
                    details["_lager_status"] = "unexpected_response"
            except PerfectDraftApiError as err:
                details["_lager_status"] = f"http_{err.status}"
            except AuthenticationError:
                details["_lager_status"] = "authentication_failed"
            except PerfectDraftConnectionError:
                details["_lager_status"] = "connection_failed"
        details["_machine_id"] = machine_id
        details["_active_keg"] = active_keg.get("kegActive") or {}
        details["_profile"] = profile
        details["_beer_data"] = self.beer_data.snapshot()
        return self._overlay_pending(details, confirm=True)

    def _schedule_shop_cache_update(
        self,
        product_ids: list[str],
        current_product_id: str | None,
    ) -> None:
        """Refresh optional shop metadata without blocking HA setup/polling."""
        if self._shop_cache_task and not self._shop_cache_task.done():
            return

        async def _refresh_shop_cache() -> None:
            try:
                await self.beer_data.async_update_shop_cache(
                    product_ids,
                    current_product_id,
                )
            except Exception as err:
                _LOGGER.debug("Optional beer shop metadata unavailable: %s", err)

        self._shop_cache_task = self._hass.async_create_task(_refresh_shop_cache())


def _product_id_from_keg(active_keg: dict[str, Any]) -> str | None:
    """Extract product ID from active keg metadata."""
    keg = active_keg.get("keg")
    if not keg:
        return None
    return str(keg).rsplit("/", 1)[-1]


def _favorite_product_ids(profile: dict[str, Any]) -> list[str]:
    """Return favourite product IDs from profile payload."""
    ratings = profile.get("customerProductRatings") or []
    product_ids: list[str] = []
    for rating in ratings:
        if not isinstance(rating, dict):
            continue
        if rating.get("active") is False or rating.get("removedAt"):
            continue
        if rating.get("favourite") is not True:
            continue
        keg = rating.get("keg")
        if keg:
            product_ids.append(str(keg).rsplit("/", 1)[-1])
    return product_ids
