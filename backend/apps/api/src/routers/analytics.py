"""Tenant-scoped manifest metadata and bounded immutable ClickHouse series pages."""
from fastapi import APIRouter,Depends,HTTPException,Query
from apps.api.src.dependencies import get_runtime_operations
from platforms.shared.adapters.analytics import AnalyticsStore
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from uuid import UUID
import json

router=APIRouter(prefix='/v1/analytics',tags=['analytics'])


def store(operations):
    if not operations.stack.unified:raise HTTPException(503,'Unified analytics is not enabled')
    return AnalyticsStore(operations.research.database_url)


@router.get('/projections')
async def projections(offset:int=Query(0,ge=0,le=1000000),limit:int=Query(20,ge=1,le=100),operations=Depends(get_runtime_operations)):
    instance=store(operations)
    try:
        pool=await instance.repository.pool()
        async with pool.acquire() as connection,connection.transaction(isolation='repeatable_read',readonly=True):
            rows=await connection.fetch('''select projection_id,kind,aggregate_id,state,series_counts,created_at,published_at from core.analytics_projections
                where tenant_id=$1::uuid order by created_at desc,projection_id desc limit $2 offset $3''',LOCAL_TENANT_ID,limit,offset)
            total=await connection.fetchval('select count(*) from core.analytics_projections where tenant_id=$1::uuid',LOCAL_TENANT_ID)
        items=[dict(row) for row in rows]
        for item in items:
            if isinstance(item['series_counts'],str):item['series_counts']=json.loads(item['series_counts'])
        return {'items':items,'total':total,'offset':offset,'limit':limit}
    finally:await instance.close()


@router.get('/projections/{projection_id}/series')
async def points(projection_id:UUID,series:str=Query(min_length=1,max_length=160),offset:int=Query(0,ge=0,le=1000000),
    limit:int=Query(1000,ge=1,le=5000),operations=Depends(get_runtime_operations)):
    instance=store(operations)
    try:
        row=await (await instance.repository.pool()).fetchrow("select state,series_counts,body_hash from core.analytics_projections where tenant_id=$1::uuid and projection_id=$2::uuid",LOCAL_TENANT_ID,str(projection_id))
        if row is None:raise HTTPException(404,'Projection not found')
        if row['state']!='READY':raise HTTPException(409,'Projection has not been verified')
        counts=json.loads(row['series_counts']) if isinstance(row['series_counts'],str) else row['series_counts']
        if series not in counts:raise HTTPException(404,'Series not found')
        return {'items':await instance.read_points(str(projection_id),series,offset,limit),'total':counts[series],
            'offset':offset,'limit':limit,'projection_hash':row['body_hash'],'storage':'CLICKHOUSE'}
    finally:await instance.close()
