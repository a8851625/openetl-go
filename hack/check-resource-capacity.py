#!/usr/bin/env python3
"""Validate CH-C5 capacity evidence; warnings are distinct from invalid input."""
import argparse,json,math,sys

def validate(report):
    def require(condition,message):
        if not condition: raise ValueError(message)
    require(report.get('format')=='openetl-runtime-capacity/v1','invalid format')
    profile=report.get('profile',{})
    require(profile.get('cpus')==2 and profile.get('memory_bytes')==1073741824 and profile.get('gomaxprocs')==2,'invalid hardware profile')
    for name in ['source_commit','source_sha256','binary_sha256','image_digest']:
        require(isinstance(report.get(name),str) and len(report[name])>=40,'missing provenance '+name)
    cases=report.get('cases',[])
    require({case.get('pipelines') for case in cases}=={1,2,4,8},'missing capacity point')
    require(type(report.get('rows_per_pipeline'))==int and report['rows_per_pipeline']>=1000,'invalid dataset count')
    require(type(report.get('policy',{}).get('rss_p95_max_bytes'))==int and 0<report['policy']['rss_p95_max_bytes']<=profile['memory_bytes'],'invalid budget policy')
    warnings=[]
    for n in [1,2,4,8]:
        points=[case for case in cases if case['pipelines']==n]
        require(len(points)==3,'three trials required per capacity point')
        for case in points:
            require(case.get('result')=='passed' and case.get('target_rows')==n*report['rows_per_pipeline'],'invalid target reconciliation')
            for name in ['throughput_rows_s','rss_p95_bytes','elapsed_seconds']:
                value=case.get(name);require(type(value) in [int,float] and math.isfinite(value) and value>0,'invalid measurement '+name)
            require(len(case.get('samples',[]))>=3,'missing raw samples')
            facts=case.get('target_facts',[])
            require(len(facts)==n and all(f.get('rows')==report['rows_per_pipeline'] and f.get('distinct_keys')==report['rows_per_pipeline'] and f.get('invalid_values')==0 for f in facts),'missing content/key reconciliation')
            for sample in case['samples']:
                require(type(sample.get('rss_bytes'))==int and sample['rss_bytes']>0,'invalid raw RSS')
                require(len(sample.get('pipelines',[]))==n and len({p.get('id') for p in sample['pipelines']})==n,'invalid raw pipeline sample')
                require(all(type(p.get('records_written'))==int and p['records_written']>=0 and isinstance(p.get('resource_budget'),dict) for p in sample['pipelines']),'missing raw budget/counter measurements')
            measured=sorted(s['rss_bytes'] for s in case['samples'])[max(0,math.ceil(.95*len(case['samples']))-1)]
            require(case['rss_p95_bytes']==measured,'RSS p95 does not match raw samples')
            require(math.isclose(case['throughput_rows_s'],case['target_rows']/case['elapsed_seconds'],rel_tol=1e-8),'throughput does not match reconciled rows/time')
            require(case.get('budget_wait_count',0)>0,'slow sink did not exercise budget backpressure')
            require(case.get('max_inflight_records',-1)<=report['limits']['max_inflight_records'] and case.get('max_inflight_records',-1)>0,'record budget exceeded/missing')
            require(case.get('max_inflight_bytes',-1)<=report['limits']['max_inflight_bytes'] and case.get('max_inflight_bytes',-1)>0,'byte budget exceeded/missing')
            if case['rss_p95_bytes']>report['policy']['rss_p95_max_bytes']:warnings.append(f'{n} pipelines trial {case["trial"]}: RSS p95 above configured budget')
    return warnings

def main():
    p=argparse.ArgumentParser();p.add_argument('report');p.add_argument('--enforce',action='store_true');a=p.parse_args()
    try:
        with open(a.report) as f:report=json.load(f)
        warnings=validate(report)
        print(json.dumps({'valid':True,'enforce':a.enforce,'warnings':warnings},indent=2))
        return 1 if a.enforce and warnings else 0
    except (ValueError,KeyError,TypeError,OSError) as error:
        print(json.dumps({'valid':False,'error':str(error)}));return 1
if __name__=='__main__':sys.exit(main())
