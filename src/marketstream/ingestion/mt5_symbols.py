"""Discover MT5 symbol specifications and validate configured symbols."""

from collections.abc import Iterable, Mapping

from marketstream.contracts.mt5 import SymbolSpec
from marketstream.ingestion.mt5_client import Mt5Client, Mt5Error, RawSymbolInfo


def raw_symbol_info_to_spec(raw: RawSymbolInfo, *, broker: str = "mt5") -> SymbolSpec:
    """Convert a raw MT5 ``symbol_info`` record to a validated SymbolSpec."""
    return SymbolSpec(
        broker=broker,
        symbol=raw.name,
        description=raw.description,
        digits=raw.digits,
        point=raw.point,
        tick_size=raw.trade_tick_size,
        tick_value=raw.trade_tick_value,
        contract_size=raw.trade_contract_size,
        volume_min=raw.volume_min,
        volume_max=raw.volume_max,
        volume_step=raw.volume_step,
        currency_profit=raw.currency_profit,
        currency_margin=raw.currency_margin,
    )


async def discover_symbol_specs(client: Mt5Client, *, broker: str = "mt5") -> dict[str, SymbolSpec]:
    """Fetch every broker symbol and convert it to a SymbolSpec by symbol."""
    specs: dict[str, SymbolSpec] = {}
    for raw in await client.list_symbols():
        spec = raw_symbol_info_to_spec(raw, broker=broker)
        specs[spec.symbol] = spec
    return specs


def validate_configured_symbols(
    configured_symbols: Iterable[str],
    specs: Mapping[str, SymbolSpec],
) -> dict[str, SymbolSpec]:
    """Return specs for the configured symbols, failing on any missing symbol."""
    selected: dict[str, SymbolSpec] = {}
    missing: list[str] = []
    for configured in configured_symbols:
        symbol = configured.strip().upper()
        spec = specs.get(symbol)
        if spec is None:
            missing.append(symbol)
        else:
            selected[symbol] = spec
    if missing:
        raise Mt5Error(
            "Configured MT5 symbols not found on broker: " + ", ".join(sorted(set(missing)))
        )
    return selected


async def sync_configured_symbols(
    client: Mt5Client,
    configured_symbols: Iterable[str],
    *,
    broker: str = "mt5",
) -> dict[str, SymbolSpec]:
    """Discover broker specs and keep only the configured symbols."""
    specs = await discover_symbol_specs(client, broker=broker)
    return validate_configured_symbols(configured_symbols, specs)
