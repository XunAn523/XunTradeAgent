-- A single local owner is deliberate for the pre-authentication MVP. The
-- owner_id key keeps the schema ready for user/account identities later.

create table if not exists local_watchlist_items (
    owner_id text not null,
    instrument_id text not null references instruments(instrument_id),
    provider_id text not null,
    sort_order bigint not null,
    added_at timestamptz not null default now(),
    primary key (owner_id, instrument_id),
    unique (owner_id, sort_order)
);

create index if not exists idx_local_watchlist_items_owner
    on local_watchlist_items (owner_id, sort_order);

-- Initial local defaults are only identifiers; every visible quote value is
-- fetched from the configured provider at read time.
insert into local_watchlist_items (owner_id, instrument_id, provider_id, sort_order)
select 'local', seed.instrument_id, 'eastmoney_public', seed.sort_order
  from (values
      ('EQUITY:CN.SSE:600519', 1::bigint),
      ('EQUITY:CN.SZSE:000001', 2::bigint)
  ) as seed(instrument_id, sort_order)
  join instruments i on i.instrument_id = seed.instrument_id
on conflict (owner_id, instrument_id) do nothing;
