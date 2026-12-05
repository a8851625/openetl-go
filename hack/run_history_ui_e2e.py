#!/usr/bin/env python3
"""Run-history failure/recovery/restart checks against a complete app container.
Uses a dedicated caller-owned data directory; no API or browser mocks.
"""
import argparse
import json
from pathlib import Path
import subprocess
import time
import urllib.error
import urllib.request
from playwright.sync_api import sync_playwright

parser=argparse.ArgumentParser()
parser.add_argument('--url',required=True)
parser.add_argument('--data-dir',required=True)
parser.add_argument('--container',required=True)
parser.add_argument('--cli',default='docker')
args=parser.parse_args()
checks=[]
def check(name, condition):
    checks.append({'name':name,'result':'passed' if condition else 'failed'})
    if not condition: raise AssertionError(name)
def request(method,path,body=None,expected=200):
    data=None if body is None else json.dumps(body).encode()
    req=urllib.request.Request(args.url+path,data=data,method=method,
        headers={'Content-Type':'application/json','X-API-Token':'it12-ui-fixture'})
    try:
        with urllib.request.urlopen(req,timeout=20) as response:
            status=response.status; value=json.load(response)
    except urllib.error.HTTPError as error:
        status=error.code; value=json.load(error)
    if expected is not None: check(method+' '+path+' status',status==expected)
    return status,value
def await_history(id, predicate):
    deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        _,value=request('GET','/api/v2/pipelines/'+id+'/history',expected=None)
        if predicate(value.get('history',[])): return value['history']
        time.sleep(.2)
    raise AssertionError('history did not settle')

deadline=time.monotonic()+30
while True:
    try:
        request('GET','/api/v2/health',expected=None); break
    except (urllib.error.URLError,ConnectionError):
        if time.monotonic()>deadline: raise
        time.sleep(.2)

data=Path(args.data_dir)
source=data/'input.jsonl'
source.write_text('{"id":1}\n')
spec={'name':'it12-history-probe','source':{'type':'file','config':{'path':'/app/data/input.jsonl','format':'json'}},
      'sink':{'type':'file_sink','config':{'output_dir':'/app/data/output','format':'jsonl'}},
      'batch_size':1,'checkpoint_interval_sec':1,'backpressure_buffer':1,
      'schedule':{'type':'cron','cron':'0 0 0 1 1 *'}}
try:
    _,created=request('POST','/api/v2/pipelines',{'spec':spec})
    id=created['id']
    source.unlink()
    status,_=request('POST','/api/v2/pipelines/'+id+'/start',expected=None)
    check('startup failure non-2xx',status>=400)
    failed=await_history(id,lambda rows: len(rows)==1 and rows[0].get('status')=='failed')[0]
    check('startup error/code/remediation persisted',bool(failed.get('last_error')) and failed.get('last_error_code')=='startup_failed' and bool(failed.get('last_error_remediation')))
    source.write_text('{"id":1}\n')
    request('POST','/api/v2/pipelines/'+id+'/start')
    rows=await_history(id,lambda rows: len(rows)==2 and rows[0].get('finished_at'))
    check('success preserves older failure',not rows[0].get('last_error') and rows[1]['id']==failed['id'] and rows[1]['last_error']==failed['last_error'])
    subprocess.run([args.cli,'restart',args.container],check=True,stdout=subprocess.DEVNULL,timeout=40)
    deadline=time.monotonic()+30
    while True:
        try:
            request('GET','/api/v2/health',expected=None); break
        except (urllib.error.URLError,ConnectionError):
            if time.monotonic()>deadline: raise
            time.sleep(.2)
    rows=await_history(id,lambda rows: len(rows)>=2)
    check('restart error fidelity',any(row['id']==failed['id'] and row.get('last_error')==failed['last_error'] for row in rows))
    with sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        page.add_init_script("localStorage.setItem('etl_api_token','it12-ui-fixture'); localStorage.setItem('etl_lang','en');")
        page.goto(args.url)
        page.wait_for_load_state('networkidle')
        # Reconnaissance of the rendered navigation precedes interaction.
        nav=page.locator('[data-nav="schedules"]:visible')
        check('schedule navigation rendered',nav.count()==1)
        nav.click()
        cells=page.locator('[data-testid="run-history-error"]')
        cells.first.wait_for()
        details=cells.locator('details').filter(has_text='startup_failed')
        check('historical error visible after restart',details.count()==1)
        details.locator('summary').click()
        check('expanded full error and remediation',failed['last_error'] in details.inner_text() and failed['last_error_remediation'] in details.inner_text())
        page.reload(); page.wait_for_load_state('networkidle')
        check('page reload keeps history',page.locator('[data-testid="run-history-error"] details').filter(has_text='startup_failed').count()==1)
        browser.close()
finally:
    print(json.dumps({'format':'openetl-run-history-e2e/v1','checks':checks},indent=2))
