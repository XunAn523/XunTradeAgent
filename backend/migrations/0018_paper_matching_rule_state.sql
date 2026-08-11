-- A triggered protective rule has no remaining open quantity.  The original
-- 0017 constraint was intentionally strict at creation time; this follow-up
-- migration preserves the immutable migration history while allowing the
-- terminal state to be represented exactly.

alter table trading.protective_exit_rules
    drop constraint if exists protective_exit_rules_remaining_quantity_check;

alter table trading.protective_exit_rules
    add constraint protective_exit_rules_remaining_quantity_check
    check (remaining_quantity >= 0);
