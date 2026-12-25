-- Private research notes keep their optional embedding on the owner row.
-- No text, identifiers or vectors are copied into the public handbook.
create function core.valid_chat_note_embedding(v real[]) returns boolean
language sql immutable strict parallel safe as $$
    select cardinality(v) = 1024 and array_ndims(v) = 1 and array_lower(v,1) = 1
       and count(x) = 1024
       and abs(sum(x::double precision * x::double precision) - 1.0) <= 0.0001
    from unnest(v) as elements(x)
$$;

alter table core.chat_saved_memories
    add column embedding real[],
    add column embedding_space text,
    add constraint chat_note_embedding_contract check (
        (embedding is null and embedding_space is null)
        or (kind = 'research' and embedding is not null and embedding_space is not null
            and embedding_space ~ '^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$'
            and core.valid_chat_note_embedding(embedding))
    );

-- Old clients can still edit plain text after rollback. Invalidate the derived
-- vector even when their update does not know about the two new columns.
create function core.invalidate_chat_note_embedding() returns trigger language plpgsql as $$
begin
    new.embedding := null;
    new.embedding_space := null;
    return new;
end;
$$;
create trigger chat_note_content_changed before update of content,kind,browser_id
    on core.chat_saved_memories for each row
    when ((old.content,old.kind,old.browser_id) is distinct from (new.content,new.kind,new.browser_id))
    execute function core.invalidate_chat_note_embedding();
