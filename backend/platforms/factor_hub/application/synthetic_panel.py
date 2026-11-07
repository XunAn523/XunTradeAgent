"""Explicit synthetic PIT revision/IPO/delisting fixture, never market data."""
from datetime import timedelta
from decimal import Decimal
import math
from scripts.register_sse_calendar import reference_calendar
from platforms.factor_hub.domain.panel_research import PanelInput
from platforms.factor_hub.domain.registry import make_formula


def synthetic_panel():
    sessions=[{'close_at':row[3],'decision_at':row[3]+timedelta(seconds=5)}
        for row in reference_calendar()['rows'] if row[4]][:60]
    members=[];facts=[];prices=[]
    for index in range(8):
        instrument=f'EQUITY:CN.SSE:SYNTHETIC{index:02}'
        start=10 if index==7 else 0
        members.append({'instrument_id':instrument,'effective_at':sessions[start]['close_at'],
            'known_at':sessions[start]['close_at']-timedelta(days=1),'active':True})
        if index==6:
            members.append({'instrument_id':instrument,'effective_at':sessions[40]['close_at'],
                'known_at':sessions[39]['close_at'],'active':False})
        facts.append({'instrument_id':instrument,'effective_at':sessions[0]['close_at'],
            'known_at':sessions[0]['close_at']-timedelta(days=1),'industry':f'SYNTHETIC_SECTOR_{index%2}',
            'free_float_market_cap':str(100000000*(index+1))})
        for day,session in enumerate(sessions):
            if day<start or (index==6 and day>=40): continue
            close=Decimal(str(10+index*.2+day*.03+math.sin(day/(3+index))*.4)).quantize(Decimal('.01'))
            prices.append({'instrument_id':instrument,'close_at':session['close_at'],
                'available_at':session['close_at']+timedelta(seconds=1),'close':str(close),'volume':'1000000'})
    # A later-known revision has an earlier economic date. Earlier as-of views
    # must retain the original industry/cap rather than rewrite their history.
    facts.append({'instrument_id':members[0]['instrument_id'],'effective_at':sessions[5]['close_at'],
        'known_at':sessions[25]['close_at'],'industry':'SYNTHETIC_SECTOR_1','free_float_market_cap':'900000000'})
    return PanelInput.model_validate({'dataset_kind':'SYNTHETIC_TECHNICAL_TEST',
        'source_label':'模拟数据 · 自有合成 PIT 面板 · 仅合同验证','universe_version':'synthetic-membership-v1',
        'sessions':sessions,'membership':members,'classifications':facts,'prices':prices,
        'formula':make_formula('MOMENTUM',{'window':3})})
