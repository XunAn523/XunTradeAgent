# Third-Party Notices

## Optional local retrieval

The model weights and tokenizers are obtained separately by the operator. See the upstream model cards for usage and distribution terms.

- [BGE-M3](https://huggingface.co/BAAI/bge-m3), [Xenova ONNX export](https://huggingface.co/Xenova/bge-m3/tree/4de13258303883538bd53b696b452bf8099f0858)
- [BGE reranker v2 M3](https://huggingface.co/BAAI/bge-reranker-v2-m3), [onnx-community ONNX export](https://huggingface.co/onnx-community/bge-reranker-v2-m3-ONNX/tree/6f5ff65298512715a1e669753bc754d2bc8f367b)
- [pgvector v0.8.1](https://github.com/pgvector/pgvector/tree/v0.8.1) in the separate database image. See its [license](https://github.com/pgvector/pgvector/blob/v0.8.1/LICENSE).

## AlphaMaster external research runtime

- Local source: `参考/AlphaMaster`, configured explicitly with `--reference-root`.
- License: upstream `LICENSE` declares GNU Affero General Public License v3, Copyright 2026 AlphaMaster Contributors.
- Integration: optional external execution; upstream source is not vendored into this repository. Each local experiment freezes the required model-core files, stateless signal helper and LICENSE in its private evidence directory, with physical SHA-256 identities.
- Target adapters: `backend/scripts/alpha_discovery.py` and `backend/platforms/factor_hub/adapters/alpha_discovery_worker.py`.
- Scope: research-only actual engine execution and recomputation. Upstream configuration, data fetchers, MT5 integration, credentials and live trading are excluded. Preserve the upstream LICENSE with the external runtime bundle.
- Acceptance and qualification limits: `docs/development/alpha-discovery-experiment.md`.

## LangAlpha Web

### Warm paper and chart palettes

- Version [`45b3a8c`](https://github.com/ginlix-ai/LangAlpha/blob/45b3a8c54147c8ed6797bc42be672419d6066714/DESIGN.md) of ginlix-ai/LangAlpha, distributed under the [Apache License 2.0](docs/licenses/LangAlpha-Apache-2.0.txt).
- The [theme tokens](https://github.com/ginlix-ai/LangAlpha/blob/45b3a8c54147c8ed6797bc42be672419d6066714/web/src/styles/tokens.css) and [MarketView chart palette](https://github.com/ginlix-ai/LangAlpha/blob/45b3a8c54147c8ed6797bc42be672419d6066714/web/src/pages/MarketView/utils/chartConstants.ts) are the starting point for `frontend/src/design-system/langalpha-colors.css`.
- The local adaptation retains the warm paper background, amber accents, candle and volume colors. It uses warm charcoal instead of near-black neutrals, adds blue information and selection states, separates start and stop controls, and matches the price marker to the last visible candle. Existing indicator periods and application behavior remain local. See [theme verification](docs/operations/local-daylight.md).

### Earlier visual baseline

- Source project: `D:\荨安\XunTardeAgent\参考\LangAlpha\web`
- Source snapshot: local reference copy inspected on 2026-07-31; the supplied reference directory does not contain Git revision metadata.
- License: Apache License 2.0; source license at `D:\荨安\XunTardeAgent\参考\LangAlpha\LICENSE`.
- Authorization: the project owner confirmed author authorization for reuse of implementation code, icons, trademarks and visual resources in this workspace.
- Reused/adapted scope: visual tokens and structural patterns from `src/styles/tokens.css`, `src/components/Sidebar/`, `src/components/Main/`, `src/pages/ChatAgent/` and `src/pages/MarketView/`; copied asset `src/assets/img/logo.svg` to `frontend/src/assets/images/langalpha-reference-logo.svg`.
- Target location: `frontend/`.
- Adaptation: stage-one static visual baseline. All reference server integration, authentication, Supabase, SSE, WebSocket, Sandbox, MCP and market-data calls are excluded; pages use only local fixtures.
- Maintenance responsibility: XunTradeAgent frontend maintainers.

## PA_Agent Research Logic

- Source project: `D:\荨安\XunTardeAgent\参考\PA_Agent`.
- Source snapshot: local reference copy inspected on 2026-08-04; the supplied reference directory does not contain Git revision metadata.
- License: source project `LICENSE`; the project owner confirmed author authorization for reuse in this workspace.
- Reused/adapted scope: the Stage 1 market-diagnosis → Stage 2 decision separation and EMA/ATR evidence approach from `pa_agent/orchestrator/two_stage.py`, `pa_agent/indicators/ema.py`, `pa_agent/indicators/atr.py`, and the Stage 2 protection-field conventions from `pa_agent/ai/stage2_normalizer.py`.
- Target location: `backend/platforms/agent_trading_hub/adapters/pa_agent/price_action_adapter.py`.
- Adaptation: rewritten against canonical Decimal market bars; no PA_Agent Provider, desktop UI, record writer, LLM credential, notification, Broker, or direct order code is imported.
- Maintenance responsibility: XunTradeAgent backend maintainers.
