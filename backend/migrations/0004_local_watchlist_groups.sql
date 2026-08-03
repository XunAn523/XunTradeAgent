-- User-defined local watchlist groups. A group is an organizational label, not
-- an instrument property: deleting it leaves its watchlist entries intact.

create table if not exists local_watchlist_groups (
    group_id uuid primary key,
    owner_id text not null,
    name text not null,
    sort_order bigint not null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (owner_id, name),
    unique (owner_id, sort_order)
);

alter table local_watchlist_items
    add column if not exists group_id uuid null
        references local_watchlist_groups(group_id) on delete set null;

create index if not exists idx_local_watchlist_groups_owner
    on local_watchlist_groups (owner_id, sort_order);

create index if not exists idx_local_watchlist_items_group
    on local_watchlist_items (owner_id, group_id, sort_order);
