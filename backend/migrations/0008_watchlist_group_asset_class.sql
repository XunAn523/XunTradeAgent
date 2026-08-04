-- Market type is the first watchlist hierarchy level; each user-defined board
-- belongs to exactly one canonical asset class.  Nullable legacy rows remain
-- readable until they can be classified from their existing members.

alter table local_watchlist_groups
    add column if not exists asset_class text null;

-- Classify a legacy group only when every current member has the same
-- canonical instrument prefix.  Mixed or empty legacy groups remain null and
-- are exposed as legacy/unclassified rather than being mislabelled.
update local_watchlist_groups as group_row
   set asset_class = inferred.asset_class
  from (
      select group_id, min(split_part(instrument_id, ':', 1)) as asset_class
        from local_watchlist_items
       where group_id is not null
       group by group_id
      having count(distinct split_part(instrument_id, ':', 1)) = 1
  ) as inferred
 where group_row.group_id = inferred.group_id
   and group_row.asset_class is null;

alter table local_watchlist_groups
    drop constraint if exists local_watchlist_groups_owner_id_name_key;

create unique index if not exists uq_local_watchlist_groups_owner_asset_name
    on local_watchlist_groups (owner_id, asset_class, lower(name));

create index if not exists idx_local_watchlist_groups_owner_asset
    on local_watchlist_groups (owner_id, asset_class, sort_order);
