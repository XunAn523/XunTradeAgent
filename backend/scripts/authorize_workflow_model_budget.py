"""Operator-only explicit budget grant. No HTTP endpoint can increase model funds."""
import argparse
import asyncio
import json
from uuid import UUID

from apps.workflow_service.bootstrap import build_workflow_repository
from platforms.workflow_hub.adapters.model_provider import ProposalProvider
from platforms.workflow_hub.application.model_proposals import ProposalService


async def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id',type=UUID,required=True)
    parser.add_argument('--authority-key',required=True)
    parser.add_argument('--max-cny',required=True)
    args=parser.parse_args()
    if not 8<=len(args.authority_key)<=160:raise ValueError('Authority receipt identity is required')
    repository=build_workflow_repository()
    if repository is None:raise ValueError('Workflow A is disabled')
    try:
        service=ProposalService(repository,None,ProposalProvider(credentials=False))
        identifier=await service.authorize(str(args.run_id),args.authority_key,args.max_cny)
        print(json.dumps({'state':'AUTHORIZED','grant_id':identifier}))
    finally:await repository.close()


if __name__=='__main__':
    try:asyncio.run(main())
    except Exception as error:
        print(json.dumps({'state':'FAILED','error_class':type(error).__name__}));raise SystemExit(1) from None
