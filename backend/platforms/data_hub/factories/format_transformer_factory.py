from __future__ import annotations

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.ports.market_format_transformer import MarketFormatTransformer
from platforms.shared.kernel.errors import UpstreamSchemaInvalidError


class FormatTransformerFactory:
    def __init__(self, transformers: list[tuple[AssetClass, str, MarketFormatTransformer]]) -> None:
        self._transformers: dict[tuple[str, AssetClass, str, str], MarketFormatTransformer] = {}
        for asset_class, data_kind, transformer in transformers:
            key = (transformer.provider_id, asset_class, data_kind, transformer.transformer_version)
            if key in self._transformers:
                raise ValueError(f"duplicate transformer registration: {key}")
            self._transformers[key] = transformer

    def resolve(
        self,
        provider_id: str,
        asset_class: AssetClass,
        data_kind: str,
        provider_schema_version: str,
    ) -> MarketFormatTransformer:
        key = (provider_id, asset_class, data_kind, provider_schema_version)
        transformer = self._transformers.get(key)
        if transformer is None:
            raise UpstreamSchemaInvalidError(
                "No transformer is registered for the provider schema",
                details={"provider_id": provider_id, "schema_version": provider_schema_version},
            )
        return transformer
