create table if not exists portfolio.watchlist_groups (
    group_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    principal_id uuid not null references core.principals(principal_id),
    market_scope text null,
    asset_class text null,
    name text not null,
    sort_order bigint not null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (tenant_id, principal_id, sort_order)
);

create unique index if not exists uq_portfolio_watchlist_groups_scope_name
    on portfolio.watchlist_groups (tenant_id, principal_id, market_scope, lower(name));

insert into portfolio.watchlist_groups (
    group_id, tenant_id, principal_id, market_scope, asset_class, name, sort_order, created_at, updated_at
)
select group_id,
       '00000000-0000-0000-0000-000000000001'::uuid,
       '00000000-0000-0000-0000-000000000002'::uuid,
       market_scope, asset_class, name, sort_order, created_at, updated_at
from public.local_watchlist_groups
on conflict (group_id) do nothing;

create table if not exists portfolio.watchlist_items (
    tenant_id uuid not null references core.tenants(tenant_id),
    principal_id uuid not null references core.principals(principal_id),
    instrument_id text not null references market.instruments(instrument_id),
    provider_id text not null references market.provider_definitions(provider_id),
    group_id uuid null references portfolio.watchlist_groups(group_id) on delete set null,
    sort_order bigint not null,
    added_at timestamptz not null default now(),
    primary key (tenant_id, principal_id, instrument_id),
    unique (tenant_id, principal_id, sort_order)
);

insert into portfolio.watchlist_items (
    tenant_id, principal_id, instrument_id, provider_id, group_id, sort_order, added_at
)
select '00000000-0000-0000-0000-000000000001'::uuid,
       '00000000-0000-0000-0000-000000000002'::uuid,
       item.instrument_id, item.provider_id, item.group_id, item.sort_order, item.added_at
from public.local_watchlist_items item
join market.provider_definitions provider on provider.provider_id = item.provider_id
on conflict (tenant_id, principal_id, instrument_id) do nothing;

create index if not exists idx_portfolio_watchlist_groups_scope
    on portfolio.watchlist_groups (tenant_id, principal_id, market_scope, sort_order);
create index if not exists idx_portfolio_watchlist_items_group
    on portfolio.watchlist_items (tenant_id, principal_id, group_id, sort_order);

create table if not exists portfolio.alert_profiles (
    alert_profile_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    principal_id uuid not null references core.principals(principal_id),
    name text not null,
    rules jsonb not null,
    state text not null default 'ACTIVE' check (state in ('ACTIVE', 'DISABLED', 'ARCHIVED')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table if not exists portfolio.portfolios (
    portfolio_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    principal_id uuid not null references core.principals(principal_id),
    name text not null,
    base_currency char(3) not null,
    state text not null default 'ACTIVE' check (state in ('ACTIVE', 'ARCHIVED')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create unique index if not exists uq_portfolio_name_per_principal
    on portfolio.portfolios (tenant_id, principal_id, lower(name));

create table if not exists portfolio.portfolio_members (
    portfolio_id uuid not null references portfolio.portfolios(portfolio_id) on delete cascade,
    instrument_id text not null references market.instruments(instrument_id),
    target_weight numeric null,
    notes text null,
    added_at timestamptz not null default now(),
    primary key (portfolio_id, instrument_id),
    check (target_weight is null or target_weight between -1 and 1)
);
