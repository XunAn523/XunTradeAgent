-- Metadata belongs to the same browser as the thread. Removing a folder
-- unfiles its threads without touching their owner, messages or activity time.
create table core.chat_folders (
    id uuid primary key,
    browser_id uuid not null,
    name text not null check (length(btrim(name)) between 1 and 48),
    unique (browser_id, id)
);
create unique index chat_folder_name_per_browser on core.chat_folders(browser_id, lower(name));

alter table core.chat_threads add column folder_id uuid,
    add constraint chat_thread_own_folder foreign key (browser_id, folder_id)
        references core.chat_folders(browser_id, id) on delete set null (folder_id);
create index chat_threads_by_folder on core.chat_threads(browser_id, folder_id) where folder_id is not null;
