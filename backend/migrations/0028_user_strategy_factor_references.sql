create table if not exists strategy.user_strategy_factor_references (
    strategy_id uuid not null,
    strategy_revision integer not null,
    alias text not null,
    factor_id uuid not null,
    factor_revision integer not null,
    publication_id uuid not null references factor.factor_publications(publication_id),
    validation_id uuid not null references factor.factor_validation_reports(validation_id),
    proof_json jsonb not null,
    created_at timestamptz not null default now(),
    primary key (strategy_id,strategy_revision,alias),
    foreign key (strategy_id,strategy_revision) references strategy.user_strategy_revisions(strategy_id,revision),
    foreign key (factor_id,factor_revision) references factor.factor_revisions(factor_id,revision)
);
create index if not exists idx_user_strategy_factor_reference on strategy.user_strategy_factor_references(factor_id,factor_revision);
