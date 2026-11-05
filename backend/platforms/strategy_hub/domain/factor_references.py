"""Static alias declarations; published evidence is resolved by application code."""
import re
from uuid import UUID


ALIAS=re.compile(r"[A-Za-z][A-Za-z0-9_]{0,39}\Z")


def factor_references(definition):
    references=definition.get("inputs",{}).get("factors",{})
    if not isinstance(references,dict) or len(references)>8:
        raise ValueError("inputs.factors must be a dictionary with at most eight aliases")
    for alias,reference in references.items():
        if not isinstance(alias,str) or not ALIAS.fullmatch(alias):
            raise ValueError("factor alias must start with a letter and contain at most 40 letters, digits or underscores")
        if not isinstance(reference,dict) or set(reference)!={"factor_id","revision"}:
            raise ValueError("each factor alias requires exactly factor_id and revision")
        if not isinstance(reference["factor_id"],str) or str(UUID(reference["factor_id"]))!=reference["factor_id"]:
            raise ValueError("factor_id must be a canonical UUID string")
        if type(reference["revision"]) is not int or not 1<=reference["revision"]<=1000000:
            raise ValueError("factor revision must be a literal positive integer, never latest")
    return references


def used_factor_aliases(expression):
    aliases={expression["args"][0]} if expression.get("op")=="context" and expression.get("name")=="factor" else set()
    for child in expression.get("args",[]):
        if isinstance(child,dict):
            aliases.update(used_factor_aliases(child))
    return aliases
