-- Promote already-admitted reference rows; no data-use or execution permissions change.
insert into market.instruments(instrument_id,asset_class,venue_id,symbol,display_name,quote_currency,volume_unit,created_at,updated_at)
select instrument_id,asset_class,venue_id,symbol,display_name,quote_currency,volume_unit,created_at,now()
from public.instruments on conflict do nothing;
insert into market.symbol_mappings(mapping_id,provider_id,provider_symbol,provider_contract,instrument_id,mapping_version,effective_from,effective_to,created_at,mapping_reason)
select s.mapping_id,s.provider_id,s.provider_symbol,s.provider_contract,s.instrument_id,s.mapping_version,s.effective_from,s.effective_to,now(),'COMPATIBILITY_PROMOTION'
from public.symbol_mappings s join market.instruments i using(instrument_id) on conflict do nothing;
