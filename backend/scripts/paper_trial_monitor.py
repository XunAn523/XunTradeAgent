"""Record immutable evidence on actual dates and financial state changes."""
import asyncio
from datetime import datetime
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import asyncpg

from scripts.synthetic_paper_feed import validate_target
from scripts.paper_trial_status import observe,write_evidence


def observation_identity(value):
    # The checked-at clock must not create an observation every 30 seconds.
    material={key:item for key,item in value.items() if key!='checked_at'}
    checked=datetime.fromisoformat(value['checked_at'])
    if checked.tzinfo is None:raise ValueError('Observation clock must include timezone')
    material['actual_check_date']=checked.astimezone(ZoneInfo('Asia/Shanghai')).date().isoformat()
    return hashlib.sha256(json.dumps(material,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def capture(database_url,state):
    validate_target(database_url)
    async def collect():
        connection=await asyncpg.connect(database_url,timeout=5,command_timeout=10)
        try:return await observe(connection)
        finally:await connection.close()
    value=asyncio.run(collect());identity=observation_identity(value)
    directory=Path(state)/'paper-observations';directory.mkdir(exist_ok=True)
    # A content identity avoids duplicate observations after controller restarts.
    target=directory/identity
    if not target.exists():write_evidence(target,value)
    from scripts.host_guardian import write
    write(Path(state)/'paper-latest.json',{**value,'observation_identity':identity,'evidence_directory':str(target)})
    return value
