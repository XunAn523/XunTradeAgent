-- Historical intents remain readable; matched retries can adopt the v1 digest.
alter table trading.order_intents add column if not exists request_hash char(64) null;
alter table trading.order_intents add column if not exists request_hash_version text null;
do $$ begin
    if not exists (select 1 from pg_constraint where conrelid='trading.order_intents'::regclass
        and conname='order_intent_request_identity') then
        alter table trading.order_intents add constraint order_intent_request_identity check (
            (request_hash is null and request_hash_version is null) or
            (request_hash is not null and request_hash_version is not null and
                request_hash ~ '^[0-9a-f]{64}$' and request_hash_version='paper-order-request-v1'));
    end if;
end $$;
