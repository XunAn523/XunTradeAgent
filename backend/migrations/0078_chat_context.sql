-- Review boundaries must survive disconnections before the first citation.
alter table core.chat_turns add column is_review boolean not null default false;
update core.chat_turns set is_review = true where sources @> '[{"tool":"memory"}]'::jsonb;

create index chat_completed_context_order on core.chat_turns(thread_id, created_at desc, id desc)
    where engine='openai' and state='completed';
-- Older API workers can still finish reviews without the new marker.
create index chat_review_context_order on core.chat_turns(thread_id, created_at desc, id desc)
    where is_review or sources @> '[{"tool":"memory"}]'::jsonb;

-- This is a disposable projection, never a second conversation log. Old threads
-- are populated lazily from the full PG history on the first ordinary follow-up.
create table core.chat_contexts (
    thread_id uuid primary key references core.chat_threads(id) on delete cascade,
    browser_id uuid not null,
    head_id uuid not null,
    boundary_id uuid,
    policy text not null,
    summary text not null check (length(summary) <= 1200),
    recent_digest text not null check (recent_digest ~ '^[0-9a-f]{64}$'),
    refreshed_at timestamptz not null default clock_timestamp()
);

-- Ordinary completion changes the head, so it needs no second write. Remove
-- the fingerprint as well for historical edits/backfills or a new review.
create function core.invalidate_chat_context() returns trigger language plpgsql as $$
begin
    if tg_op <> 'INSERT' then
        delete from core.chat_contexts where thread_id = old.thread_id;
    end if;
    if tg_op <> 'DELETE' then
        delete from core.chat_contexts where thread_id = new.thread_id;
    end if;
    return null;
end;
$$;
create trigger chat_context_history_changed after update or delete on core.chat_turns
    for each row when (old.state='completed' or old.is_review)
    execute function core.invalidate_chat_context();
create trigger chat_context_history_added after insert on core.chat_turns
    for each row when (new.state='completed' or new.is_review)
    execute function core.invalidate_chat_context();
