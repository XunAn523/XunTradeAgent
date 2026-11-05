"""Every concrete production event must have an explicitly provisioned topic."""
import ast
from pathlib import Path
import re


def test_all_concrete_outbox_events_are_in_bootstrap_topics():
    backend=Path(__file__).resolve().parents[2]
    compose=(backend.parent/'infra/compose/compose.yaml').read_text(encoding='utf-8')
    block=re.search(r'for topic in\s+(.*?)\s*;\s*do',compose,re.S)
    assert block is not None
    topics=set(block.group(1).split())
    emitted={}
    for directory in (backend/'apps',backend/'platforms'):
        for file in directory.rglob('*.py'):
            if 'tests' in file.relative_to(backend).parts:
                continue
            for node in ast.walk(ast.parse(file.read_text(encoding='utf-8'))):
                if (isinstance(node,ast.Call) and isinstance(node.func,ast.Attribute) and node.func.attr=='create'
                        and isinstance(node.func.value,ast.Name) and node.func.value.id=='EventEnvelope'
                        and node.args and isinstance(node.args[0],ast.Constant) and isinstance(node.args[0].value,str)):
                    emitted.setdefault(node.args[0].value,[]).append(str(file.relative_to(backend)))
    assert emitted and not set(emitted)-topics,{key:value for key,value in emitted.items() if key not in topics}
