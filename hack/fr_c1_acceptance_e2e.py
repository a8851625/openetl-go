#!/usr/bin/env python3
"""Run the unchanged full multi-table case set with real Podman healthchecks."""
import argparse
from pathlib import Path
import traceback

from multi_table_ui_e2e import MultiTableUI
from first_sync_ui_e2e import FirstSyncUI


class AcceptanceUI(MultiTableUI):
    def compose(self,*args,check=True):
        if args==('up','-d') and Path(self.cli).name=='podman':
            super().compose('up','-d','mysql','clickhouse',check=check)
            for name in ('mysql','clickhouse'):
                self.wait('actual '+name+' healthcheck',lambda name=name:self.command([self.cli,'healthcheck','run',self.project+'-'+name],check=False).returncode==0)
        return super().compose(*args,check=check)


class FirstAcceptanceUI(FirstSyncUI):
    def compose(self,*args,check=True):
        if args==('up','-d') and Path(self.cli).name=='podman':
            super().compose('up','-d','mysql','clickhouse',check=check)
            for name in ('mysql','clickhouse'):
                self.wait('actual '+name+' healthcheck',lambda name=name:self.command([self.cli,'healthcheck','run',self.project+'-'+name],check=False).returncode==0)
        return super().compose(*args,check=check)


def main():
    p=argparse.ArgumentParser();p.add_argument('--cli',required=True);p.add_argument('--image',required=True);p.add_argument('--out',type=Path,required=True);p.add_argument('--flow',choices=('multi','first'),default='multi');a=p.parse_args();a.out.mkdir(parents=True,exist_ok=False)
    probe=(AcceptanceUI if a.flow=='multi' else FirstAcceptanceUI)(a.cli,a.image,a.out,'all')
    try:probe.run()
    except Exception as error:
        probe.receipt.update(result='failed',error=probe.safe(error),error_trace=probe.safe(traceback.format_exc()));print('ERROR '+probe.safe(error),flush=True)
    finally:probe.close()
    return 0 if probe.receipt.get('result')=='passed' else 1

if __name__=='__main__':raise SystemExit(main())
