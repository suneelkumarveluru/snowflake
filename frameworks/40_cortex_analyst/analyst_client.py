"""Cortex Analyst client. SQL returned by the service is displayed as a draft, never executed."""
import argparse
import os
import re


def make_request(account, question):
    if not re.fullmatch(r'[A-Za-z0-9-]+',account): raise ValueError('Invalid account hostname prefix')
    if not question.strip() or len(question)>1000: raise ValueError('Question must be 1–1000 characters')
    return f'https://{account}.snowflakecomputing.com/api/v2/cortex/analyst/message', {
        'messages':[{'role':'user','content':[{'type':'text','text':question}]}],
        'semantic_view':'SF_FRAMEWORKS.F40_CORTEX_ANALYST.SALES_SEMANTIC','stream':False}


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--account',required=True); p.add_argument('--question',required=True); p.add_argument('--execute',action='store_true'); a=p.parse_args()
    url,payload=make_request(a.account,a.question)
    if not a.execute: print(payload); return
    import requests
    token=os.environ['SNOWFLAKE_ANALYST_TOKEN']
    response=requests.post(url,json=payload,headers={'Authorization':f'Bearer {token}'},timeout=60,allow_redirects=False)
    response.raise_for_status()
    for block in response.json().get('message',{}).get('content',[]):
        if block.get('type')=='sql': print('SQL DRAFT (human review required):',block.get('statement',''))
        elif block.get('type')=='text': print(block.get('text',''))


if __name__=='__main__': main()
