-- Consent is browser-local. Saving an item never enables external recall by itself.
create table core.chat_memory_settings (
    browser_id uuid primary key,
    enabled boolean not null default false
);
create table core.chat_saved_memories (
    id uuid primary key,
    browser_id uuid not null references core.chat_memory_settings(browser_id) on delete cascade,
    kind text not null check (kind in ('preference', 'research')),
    content text not null check (length(content) between 1 and 400),
    updated_at timestamptz not null default clock_timestamp(),
    unique(browser_id, kind, content)
);
create index chat_memories_by_browser on core.chat_saved_memories(browser_id,updated_at desc,id);
