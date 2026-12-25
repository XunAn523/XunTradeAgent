-- Private browser conversations in the local single-user deployment.
create table if not exists core.chat_threads (
    id uuid primary key,
    browser_id uuid not null,
    title text not null check (length(title) between 1 and 120),
    updated_at timestamptz not null default clock_timestamp()
);
create index if not exists chat_threads_by_client on core.chat_threads(browser_id, updated_at desc);
create table if not exists core.chat_turns (
    id uuid primary key,
    thread_id uuid not null references core.chat_threads(id) on delete cascade,
    question text not null,
    answer text not null default '',
    sources jsonb not null default '[]',
    engine text not null,
    state text not null check (state in ('running','completed','stopped','failed')),
    created_at timestamptz not null default clock_timestamp()
);
create index if not exists chat_turns_by_time on core.chat_turns(thread_id, created_at);
create unique index if not exists chat_one_running_turn on core.chat_turns(thread_id) where state='running';
