-- Immutable releases coexist during rolling upgrades. Never index a user's messages.
create table core.chat_knowledge_releases (
    revision text primary key check(length(revision) = 64),
    space text not null,
    chunk_count integer not null check(chunk_count > 0),
    dimension_count integer not null check(dimension_count > 0),
    created_at timestamptz not null default clock_timestamp()
);

-- A sparse normalized vector is represented by its non-zero coordinates.
-- The primary key is the inverted index used to score only intersecting features.
create table core.chat_knowledge_vectors (
    revision text not null references core.chat_knowledge_releases(revision),
    term text not null,
    chunk_id text not null,
    weight double precision not null check(weight > 0 and weight <= 1),
    primary key (revision, term, chunk_id)
);
