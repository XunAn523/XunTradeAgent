"""Provider-schema to canonical-converter registry."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import cast

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.ports.market_format_transformer import (
    MarketFormatTransformer,
    ProviderPayloadTransformer,
)
from platforms.shared.kernel.errors import UpstreamSchemaInvalidError


@dataclass(frozen=True, slots=True)
class TransformerRegistration:
    """One lossless conversion route for one provider schema and asset class."""

    asset_class: AssetClass
    data_kind: MarketDataKind
    transformer: ProviderPayloadTransformer


class FormatTransformerFactory:
    """Resolves converters without coupling an application service to a source."""

    def __init__(self, registrations: Iterable[TransformerRegistration]) -> None:
        self._transformers: dict[
            tuple[str, AssetClass, MarketDataKind, str], ProviderPayloadTransformer
        ] = {}
        for registration in registrations:
            transformer = registration.transformer
            if transformer.data_kind is not registration.data_kind:
                raise ValueError(
                    "Transformer registration data kind does not match transformer metadata"
                )
            key = (
                transformer.provider_id,
                registration.asset_class,
                registration.data_kind,
                # Source schema can stay fixed across normalization revisions.
                getattr(transformer, "provider_schema_version", transformer.transformer_version),
            )
            if key in self._transformers:
                raise ValueError(f"duplicate transformer registration: {key}")
            self._transformers[key] = transformer

    def resolve(
        self,
        provider_id: str,
        asset_class: AssetClass,
        data_kind: MarketDataKind,
        provider_schema_version: str,
    ) -> ProviderPayloadTransformer:
        key = (provider_id, asset_class, data_kind, provider_schema_version)
        transformer = self._transformers.get(key)
        if transformer is None:
            raise UpstreamSchemaInvalidError(
                "No transformer is registered for the provider schema",
                details={
                    "provider_id": provider_id,
                    "asset_class": asset_class.value,
                    "data_kind": data_kind.value,
                    "schema_version": provider_schema_version,
                },
            )
        return transformer

    def resolve_bar(
        self,
        provider_id: str,
        asset_class: AssetClass,
        provider_schema_version: str,
    ) -> MarketFormatTransformer:
        """Return the BAR converter while keeping other payload kinds isolated."""

        return cast(
            MarketFormatTransformer,
            self.resolve(
                provider_id,
                asset_class,
                MarketDataKind.BAR,
                provider_schema_version,
            ),
        )
