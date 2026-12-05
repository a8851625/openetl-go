#!/usr/bin/env python3
import copy,importlib.util,json,subprocess,sys,tempfile,unittest
from pathlib import Path
SCRIPT=Path(__file__).with_name('check-resource-capacity.py')
class CapacityGate(unittest.TestCase):
 def fixture(self):
  report={'format':'openetl-runtime-capacity/v1','source_commit':'a'*40,'source_sha256':'b'*64,'binary_sha256':'c'*64,'image_digest':'d'*64,'profile':{'cpus':2,'memory_bytes':1073741824,'gomaxprocs':2},'rows_per_pipeline':1000,'limits':{'max_inflight_records':4,'max_inflight_bytes':1000},'policy':{'rss_p95_max_bytes':1000},'cases':[]}
  for n in [1,2,4,8]:
   for trial in [1,2,3]:report['cases'].append({'pipelines':n,'trial':trial,'result':'passed','target_rows':n*1000,'target_facts':[{'rows':1000,'distinct_keys':1000,'invalid_values':0} for _ in range(n)],'throughput_rows_s':n*1000/10,'elapsed_seconds':10,'rss_p95_bytes':500,'max_inflight_records':4,'max_inflight_bytes':800,'budget_wait_count':1,'samples':[{'rss_bytes':500,'pipelines':[{'id':str(i),'records_written':1,'resource_budget':{}} for i in range(n)]} for _ in range(3)]})
  return report
 def run_gate(self,report,enforce=False):
  with tempfile.TemporaryDirectory() as directory:
   path=Path(directory)/'report.json';path.write_text(json.dumps(report));result=subprocess.run([sys.executable,str(SCRIPT),str(path)]+(['--enforce'] if enforce else []),capture_output=True,text=True)
  return result.returncode,json.loads(result.stdout)
 def test_warning_and_enforce(self):
  report=self.fixture();self.assertEqual(self.run_gate(report,True)[0],0)
  report['policy']['rss_p95_max_bytes']=100
  code,value=self.run_gate(report);self.assertEqual(code,0);self.assertTrue(value['warnings'])
  self.assertEqual(self.run_gate(report,True)[0],1)
 def test_invalid_evidence_always_fails(self):
  for mutate in [lambda r:r.pop('binary_sha256'),lambda r:r['cases'].pop(),lambda r:r['cases'][0].update(samples=[]),lambda r:r['cases'][0].update(throughput_rows_s=float('nan')),lambda r:r['cases'][0]['samples'][0].pop('rss_bytes'),lambda r:r['cases'][0].update(target_facts=[]),lambda r:r['cases'][0].update(rss_p95_bytes=501),lambda r:r['cases'][0].update(budget_wait_count=0)]:
   report=self.fixture();mutate(report)
   for mode in [False,True]:code,value=self.run_gate(report,mode);self.assertEqual(code,1);self.assertFalse(value['valid'])
if __name__=='__main__':unittest.main()
