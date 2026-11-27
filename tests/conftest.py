"""Lightweight Home Assistant shims so integration modules can be unit-tested without full HA."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
import importlib
import logging
from pathlib import Path
import sys
import types
from typing import Any, Generic, TypeVar
import voluptuous as vol

ROOT = Path(__file__).resolve().parent.parent
PKG_NAME = "huawei_solar_component"


def _install_homeassistant_stubs() -> None:
    """Register minimal `homeassistant` stub modules if HA is not installed."""
    if "homeassistant" in sys.modules:
        return

    ha = types.ModuleType("homeassistant")
    ha.__path__ = []
    sys.modules["homeassistant"] = ha

    # homeassistant.core
    core = types.ModuleType("homeassistant.core")

    class HomeAssistant:
        pass

    def callback(func: Any) -> Any:
        return func

    core.HomeAssistant = HomeAssistant
    core.callback = callback
    sys.modules["homeassistant.core"] = core

    # homeassistant.const
    const = types.ModuleType("homeassistant.const")
    const.CONF_HOST = "host"
    const.CONF_PASSWORD = "password"
    const.CONF_PORT = "port"
    const.CONF_TYPE = "type"
    const.CONF_USERNAME = "username"
    sys.modules["homeassistant.const"] = const

    # homeassistant.config_entries
    config_entries = types.ModuleType("homeassistant.config_entries")
    config_entries.ConfigFlowResult = dict[str, Any]

    class ConfigEntry:
        def __init__(
            self,
            *,
            data: dict[str, Any] | None = None,
            options: dict[str, Any] | None = None,
            entry_id: str = "test_entry",
        ) -> None:
            self.data = data or {}
            self.options = options or {}
            self.entry_id = entry_id

    class ConfigFlow:
        def __init_subclass__(cls, **kwargs: Any) -> None:
            super().__init_subclass__()

    class OptionsFlow:
        def __init__(self) -> None:
            self.config_entry: ConfigEntry = ConfigEntry()

        def async_show_form(
            self,
            *,
            step_id: str,
            data_schema: Any = None,
            errors: dict[str, str] | None = None,
        ) -> dict[str, Any]:
            return {
                "type": "form",
                "step_id": step_id,
                "data_schema": data_schema,
                "errors": errors or {},
            }

        def async_create_entry(
            self, *, title: str = "", data: dict[str, Any]
        ) -> dict[str, Any]:
            return {"type": "create_entry", "title": title, "data": data}

    config_entries.ConfigEntry = ConfigEntry
    config_entries.ConfigFlow = ConfigFlow
    config_entries.OptionsFlow = OptionsFlow
    sys.modules["homeassistant.config_entries"] = config_entries
    ha.config_entries = config_entries

    # homeassistant.helpers
    helpers = types.ModuleType("homeassistant.helpers")
    helpers.__path__ = []
    sys.modules["homeassistant.helpers"] = helpers

    # homeassistant.helpers.config_validation
    cv = types.ModuleType("homeassistant.helpers.config_validation")
    cv.port = vol.All(vol.Coerce(int), vol.Range(min=1, max=65535))
    sys.modules["homeassistant.helpers.config_validation"] = cv

    # homeassistant.helpers.debounce
    debounce = types.ModuleType("homeassistant.helpers.debounce")

    class Debouncer:
        pass

    debounce.Debouncer = Debouncer
    sys.modules["homeassistant.helpers.debounce"] = debounce

    # homeassistant.helpers.device_registry
    device_registry = types.ModuleType("homeassistant.helpers.device_registry")
    device_registry.DeviceInfo = dict
    device_registry.ChildDeviceInfo = dict
    sys.modules["homeassistant.helpers.device_registry"] = device_registry

    # homeassistant.helpers.selector
    selector = types.ModuleType("homeassistant.helpers.selector")

    class NumberSelectorMode:
        BOX = "box"
        SLIDER = "slider"

    class SelectSelectorMode:
        DROPDOWN = "dropdown"

    @dataclass
    class NumberSelectorConfig:
        min: float | None = None
        max: float | None = None
        step: float | None = None
        unit_of_measurement: str | None = None
        mode: str = NumberSelectorMode.BOX

    class NumberSelector:
        def __init__(self, config: NumberSelectorConfig) -> None:
            self.config = config

        def __call__(self, value: Any) -> float | int:
            num = float(value)
            if self.config.min is not None and num < self.config.min:
                raise vol.Invalid(f"Value {num} is below minimum {self.config.min}")
            if self.config.max is not None and num > self.config.max:
                raise vol.Invalid(f"Value {num} is above maximum {self.config.max}")
            return num

    @dataclass
    class SelectSelectorConfig:
        options: list[str]
        mode: str = SelectSelectorMode.DROPDOWN

    class SelectSelector:
        def __init__(self, config: SelectSelectorConfig) -> None:
            self.config = config

        def __call__(self, value: Any) -> str:
            if value not in self.config.options:
                raise vol.Invalid(f"Invalid option: {value}")
            return str(value)

    class SerialPortSelector:
        def __call__(self, value: Any) -> str:
            return str(value)

    selector.NumberSelector = NumberSelector
    selector.NumberSelectorConfig = NumberSelectorConfig
    selector.NumberSelectorMode = NumberSelectorMode
    selector.SelectSelector = SelectSelector
    selector.SelectSelectorConfig = SelectSelectorConfig
    selector.SelectSelectorMode = SelectSelectorMode
    selector.SerialPortSelector = SerialPortSelector
    sys.modules["homeassistant.helpers.selector"] = selector

    # homeassistant.helpers.update_coordinator
    uc = types.ModuleType("homeassistant.helpers.update_coordinator")
    T = TypeVar("T")

    class UpdateFailed(Exception):
        def __init__(self, *args: Any, retry_after: float | None = None) -> None:
            super().__init__(*args)
            self.retry_after = retry_after

    class DataUpdateCoordinator(Generic[T]):
        def __init__(
            self,
            hass: HomeAssistant,
            logger: logging.Logger,
            *,
            name: str,
            update_interval: timedelta | None = None,
            update_method: Callable[[], Awaitable[T]] | None = None,
            request_refresh_debouncer: Any = None,
        ) -> None:
            self.hass = hass
            self.logger = logger
            self.name = name
            self.update_interval = update_interval
            self.update_method = update_method
            self.data: T | None = None
            self._contexts: list[Any] = []

        def async_contexts(self) -> list[Any]:
            return list(self._contexts)

        async def async_refresh(self) -> None:
            self.data = await self._async_update_data()

        async def _async_update_data(self) -> T:
            raise NotImplementedError

    uc.DataUpdateCoordinator = DataUpdateCoordinator
    uc.UpdateFailed = UpdateFailed
    sys.modules["homeassistant.helpers.update_coordinator"] = uc


def _register_component_package() -> None:
    """Register the repo root as a synthetic package so relative imports work without colliding with the `huawei_solar` PyPI library."""
    if PKG_NAME in sys.modules:
        return

    pkg = types.ModuleType(PKG_NAME)
    pkg.__path__ = [str(ROOT)]
    pkg.__package__ = PKG_NAME
    sys.modules[PKG_NAME] = pkg


_install_homeassistant_stubs()
_register_component_package()


def load_component_module(module_name: str) -> Any:
    """Import a module from the integration repo (e.g., 'scheduler', 'update_coordinator')."""
    return importlib.import_module(f"{PKG_NAME}.{module_name}")
