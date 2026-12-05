#!/usr/bin/env python3
"""Owned SQLite/MySQL/Postgres migration, retention and backup acceptance.

Run with the container CLI selected by hack/container-cli.sh. Credentials and
host-backed dependency data exist only for this invocation; no user DB is used.
"""
import argparse,json,os,secrets,shutil,subprocess,time,uuid
from pathlib import Path

p=argparse.ArgumentParser();p.add_argument('--cli',required=True);p.add_argument('--output',required=True);a=p.parse_args()
root=Path(__file__).resolve().parents[1];private=root/'.test'/('it12-diag-db-'+uuid.uuid4().hex[:10]);private.mkdir(parents=True)
password=secrets.token_hex(24);created=[];report={'format':'openetl-diagnostic-storage/v1','results':[]}
def cli(*args):
 r=subprocess.run([a.cli,*map(str,args)],capture_output=True,text=True,timeout=180)
 if r.returncode:raise RuntimeError(r.stderr.replace(password,'[redacted]'))
 return r.stdout.strip()
def wait(check):
 end=time.monotonic()+90
 while time.monotonic()<end:
  try:
   if check():return
  except Exception:pass
  time.sleep(.5)
 raise RuntimeError('owned metadata database not ready')
try:
 for backend,image,target in [('mysql','docker.io/library/mysql:8.0','/var/lib/mysql'),('postgres','docker.io/library/postgres:16-alpine','/var/lib/postgresql/data')]:
  name=private.name+'-'+backend;data=private/backend;data.mkdir();data.chmod(0o777);created.append(name)
  env=private/(backend+'.env');env.write_text(('MYSQL_ROOT_PASSWORD=' if backend=='mysql' else 'POSTGRES_PASSWORD=')+password+'\n');env.chmod(0o600)
  port='3306' if backend=='mysql' else '5432'
  cli('run','-d','--name',name,'--env-file',env,'-p','127.0.0.1::'+port,'-v',str(data)+':'+target,image)
  if backend=='mysql':
   wait(lambda:cli('exec',name,'mysqladmin','-uroot','-p'+password,'ping')=='mysqld is alive')
   cli('exec',name,'mysql','-uroot','-p'+password,'-e','CREATE DATABASE diag_test; CREATE DATABASE backup_test;')
  else:
   wait(lambda:'accepting connections' in cli('exec',name,'pg_isready','-U','postgres'))
   for db in ['diag_test','backup_test']:cli('exec',name,'createdb','-U','postgres',db)
  mapped=cli('port',name,port).split(':')[-1]
  def dsn(db):return ('root:'+password+'@tcp(127.0.0.1:'+mapped+')/'+db+'?parseTime=true&multiStatements=true') if backend=='mysql' else ('postgres://postgres:'+password+'@127.0.0.1:'+mapped+'/'+db+'?sslmode=disable')
  tests=private/(backend+'-tests.env');tests.write_text(('MYSQL_DSN' if backend=='mysql' else 'POSTGRES_DSN')+'='+dsn('diag_test')+'\nBACKUP_TEST_'+backend.upper()+'_DSN='+dsn('backup_test')+'\nBACKUP_TEST_REQUIRED='+backend+'\nTMPDIR=/runtime-test-tmp\nGOTMPDIR=/tmp\n');tests.chmod(0o600)
  command='go test -race -p 1 -count=1 -timeout=300s -v -run "Test'+('MySQL' if backend=='mysql' else 'Postgres')+'Conformance|TestBackupRestoreConformance/'+backend+'" ./internal/etl/storage ./internal/etl/storage/backup'
  args=['run','--rm','--network','host','--tmpfs','/runtime-test-tmp:rw,size=512m','--env-file',str(tests),'-v',str(root)+':/workspace','-v',str(root/'.tmp-go-cache-race/it12-modcache')+':/go','-v',str(root/'.tmp-go-cache-race/it12-cache')+':/root/.cache/go-build','-v',str(root/'.tmp-go-cache-race/it12-tmp')+':/tmp','-w','/workspace','etl-go-dev:latest','sh','-c',command]
  result=subprocess.run([a.cli,*args],capture_output=True,text=True,timeout=600)
  log=Path(a.output).with_suffix('.'+backend+'.log');log.write_text(command+'\n'+(result.stdout+result.stderr).replace(password,'[redacted]')+'\n[exit code: '+str(result.returncode)+']\n')
  report['results'].append({'backend':backend,'image':image,'digest':cli('image','inspect',image,'--format','{{.Id}}'),'result':'passed' if result.returncode==0 else 'failed','command':command,'log':str(log)})
  print(backend,'exit',result.returncode,flush=True)
  if result.returncode:raise RuntimeError('metadata acceptance failed: '+backend)
finally:
 Path(a.output).write_text(json.dumps(report,indent=2)+'\n')
 for name in reversed(created):
  try:cli('rm','-f',name)
  except Exception:pass
 shutil.rmtree(private,ignore_errors=True)
