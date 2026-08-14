-- Python is the source language for all new user-authored strategies.
-- JSON rows from the short-lived prior MVP remain readable so they can be
-- manually rewritten and saved as Python without data loss.

alter table strategy.user_strategy_drafts
    drop constraint if exists user_strategy_drafts_source_format_check;
alter table strategy.user_strategy_drafts
    add constraint user_strategy_drafts_source_format_check
    check (source_format in ('JSON', 'PYTHON'));

alter table strategy.user_strategy_revisions
    drop constraint if exists user_strategy_revisions_source_format_check;
alter table strategy.user_strategy_revisions
    add constraint user_strategy_revisions_source_format_check
    check (source_format in ('JSON', 'PYTHON'));
