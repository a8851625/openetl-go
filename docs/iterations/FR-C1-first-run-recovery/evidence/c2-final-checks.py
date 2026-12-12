"""Offline FR-C1 closeout: validate retained evidence and current worktree identity."""
from pathlib import Path
import hashlib
import json
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[4]
EVIDENCE = Path(__file__).resolve().parent
SOURCE = ROOT / '.test/fr-c1-20261210/source-fixed'
CANDIDATE = SOURCE / '.test/candidate'
COMMIT = '37b3254d5ea86ab83355836af0cb1cb7caf32023'
MAIN = '7665e68fa84974fef72bae09b6b64cda6c9922e6'
CHECKS = []


def run(*args):
    return subprocess.check_output(args, cwd=ROOT)


def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def read(name):
    return json.loads((EVIDENCE / name).read_text())


def check(name, condition):
    if not condition:
        raise AssertionError(name)
    CHECKS.append({'name': name, 'result': 'passed'})
    print(f'PASS {name}')


def purpose(path):
    if path.startswith('internal/etl/storage/'):
        return 'F1/F4/F6 atomic receipts and summaries; migration40/backup6, legacy-v5 file decoder and three-backend regression'
    if path.startswith('internal/etl/server/'):
        return 'F1–F4 keyed submission/lifecycle, current-generation first run, safe persisted verification and API/race coverage'
    if path.startswith(('internal/etl/pipeline/', 'internal/etl/source/', 'internal/etl/core/')):
        return 'F3 current-generation read and actual sink ACK observations; lifecycle/source regression'
    if path.startswith('web/'):
        return 'F1–F5 same-ID wizard recovery, milestones, latest verification, API/types/i18n and meaningful frontend coverage'
    if path.startswith('resource/public/'):
        return 'F5/F6 regenerated embedded frontend matching final source and candidate; replace old asset filenames'
    if path.startswith('hack/'):
        return 'F1–F6 real app/UI/data failure and recovery fixtures; retain original mandatory cases'
    if path.startswith('docs/iterations/FR-C1-first-run-recovery/'):
        return 'F1–F6 bounded claims, requirement trace, retained raw success/failure evidence, acceptance and final closeout checks'
    if path in ('docs/ROADMAP.zh.md', 'docs/iterations/README.md'):
        return 'FR-C1 roadmap priority/status/evidence reconciliation; preserve pre-existing user planning and historical snapshots'
    if path.startswith('docs/') or path == 'CHANGELOG.zh.md':
        return 'F1–F5 API/runtime/runbook and unreleased behavior documentation with conservative delivery semantics'
    raise AssertionError(f'unexplained changed path: {path}')


def main():
    for name in ('c2-final-checks.json', 'c2-final-checks.log', 'c2-change-inventory.json'):
        (EVIDENCE / name).touch(exist_ok=True)
    check('main HEAD unchanged', run('git', 'rev-parse', 'HEAD').decode().strip() == MAIN)
    check('isolated final source commit exists', run('git', '-C', str(SOURCE), 'rev-parse', 'HEAD').decode().strip() == COMMIT)
    rows = run('git', '-C', str(SOURCE), 'ls-tree', '-rz', '--full-tree', COMMIT).split(b'\0')
    drift = []
    compared = 0
    for row in rows:
        if not row:
            continue
        metadata, raw_path = row.split(b'\t', 1)
        path = raw_path.decode()
        if path.startswith('docs/') or path == 'CHANGELOG.zh.md':
            continue
        mode, kind, expected = metadata.split()
        target = ROOT / path
        if kind != b'blob' or not target.is_file():
            drift.append(path)
            continue
        content = target.read_bytes()
        actual = hashlib.sha1(f'blob {len(content)}\0'.encode() + content).hexdigest().encode()
        if actual != expected:
            drift.append(path)
        compared += 1
    check(f'current non-document source matches final commit ({compared} files, drift 0)', not drift)
    provenance = read('c2-fixed-final-provenance.json')
    check('recorded final provenance matches', provenance['source_commit'] == COMMIT and provenance['main_head'] == MAIN and not provenance['runtime_source_drift'])
    for item in provenance['public_assets_match']:
        check('public asset ' + item['path'], sha(ROOT / item['path']) == item['sha256'])
    for path in provenance['protected_policy_unchanged']:
        check('protected gate/policy unchanged ' + path, (ROOT / path).read_bytes() == run('git', 'show', MAIN + ':' + path))

    candidate = read('c2-fixed-candidate.json')
    certificate = read('c2-fixed-certification.json')
    check('clean final candidate source', candidate['source']['commit'] == COMMIT and candidate['source']['dirty'] is False)
    check('candidate/certification identity', certificate['source_commit'] == COMMIT and certificate['candidate_sha256'] == sha(EVIDENCE / 'c2-fixed-candidate.json') and certificate['image_id'] == candidate['image']['id'] and certificate['image_binary_sha256'] == candidate['image']['binary_sha256'])
    check('25 original candidate cases passed on final image/binary', certificate['result'] == 'passed' and len(certificate['cases']) == 25 and all(c['result'] == 'passed' and c['exit_code'] == 0 and c['source_commit'] == COMMIT and c['execution_image_id'] == candidate['image']['id'] and c['binary_sha256'] == candidate['image']['binary_sha256'] for c in certificate['cases']))
    for collection in ('archives', 'binaries'):
        check('10 ' + collection, len(candidate[collection]) == 10)
        for asset in candidate[collection]:
            check(collection + ' bytes ' + asset['path'], sha(CANDIDATE / asset['path']) == asset['sha256'])
    check('candidate image archive bytes', sha(CANDIDATE / candidate['image']['archive']) == candidate['image']['archive_sha256'])
    check('candidate bundle bytes', sha(CANDIDATE / 'candidate-bundle.tar.gz') == (EVIDENCE / 'c2-fixed-candidate-bundle.sha256').read_text().split()[0])
    check('source bundle retained', (ROOT / '.test/fr-c1-20261210/final-source.bundle').is_file())
    tagged = list((EVIDENCE / 'c2-fixed-tagged-paths').glob('*.json'))
    check('7 tagged paths on final commit/binary', len(tagged) == 7 and all((d := json.loads(p.read_text()))['result'] == 'passed' and d['commit'] == COMMIT and d['asset']['binary_sha256'] == candidate['image']['binary_sha256'] and all(c['result'] == 'passed' for c in d['checks']) for p in tagged))
    connectors = read('c2-fixed-connector-evidence.json')
    check('16 final strict connector records', len(connectors['records']) == 16 and connectors['certified_commit'] == COMMIT and sha(EVIDENCE / 'c2-fixed-connector-evidence.json') == certificate['connector_evidence_sha256'])
    for name, count in (('first-sync', 119), ('multi-table', 136)):
        result = read('c2-fixed-' + name + '-result.json')
        check(f'final {name} UI {count}/{count} and cleanup', result['result'] == 'passed' and result['cleanup_passed'] is True and len(result['checks']) == count and all(c['result'] == 'passed' for c in result['checks']) and result['executable_sha256'] == candidate['image']['binary_sha256'])
    check('readiness passed', read('c2-fixed-readiness-result.json')['result'] == 'passed')
    aggregate = read('c2-fixed-source-aggregate.json')
    check('10 source jobs passed, empty allowlist', aggregate['source_commit'] == COMMIT and aggregate['result'] == 'passed' and aggregate['exit_code'] == 0 and not aggregate['allowlist'] and len(aggregate['jobs']) == 10 and all(j['result'] == 'passed' and j['exit_code'] == 0 for j in aggregate['jobs']))
    for job in aggregate['jobs']:
        if 'log' in job:
            check('source job log hash ' + job['name'], sha(job['log']) == job['log_sha256'])
        else:
            check('source benchmark measurement hash', job['source_commit'] == COMMIT and job['measurement_sha256'] == sha(EVIDENCE / 'c2-fixed-baseline-result.json'))
            for name, expected in job['commands'].items():
                check('source benchmark command hash ' + name, sha(EVIDENCE / name) == expected)
    delivery = read('c2-fixed-delivery.json')
    check('original local Delivery and evidence hashes passed', delivery['result'] == 'passed' and delivery['exit_code'] == 0 and delivery['source_commit'] == COMMIT and all(v['result'] == 'success' for v in delivery['needs'].values()) and delivery['source_aggregate_sha256'] == sha(EVIDENCE / 'c2-fixed-source-aggregate.json') and delivery['candidate_certification_sha256'] == sha(EVIDENCE / 'c2-fixed-certification.json'))
    for backend in ('sqlite', 'mysql', 'postgres'):
        backup = read('c2-fixed-backup-volume-' + backend + '.json')
        secret = read('c2-fixed-secret-artifacts-' + backend + '.json')
        check('real full backup and secret artifacts ' + backend, backup['result'] == 'passed' and backup['rows_per_history_table'] == 100037 and backup['export_large']['exit_code'] == 0 and backup['restore_large']['exit_code'] == 0 and all(v == 'passed' for v in secret['checks'].values()))
    baseline = read('c2-fixed-baseline-result.json')
    check('valid resource baseline, four variants, three startup/restore trials', baseline['source']['commit'] == COMMIT and baseline['status'] == 'passed' and not baseline['warnings'] and len(baseline['images']) == 4 and len(baseline['runtime']['cold_trials']) == 3 and len(baseline['runtime']['restore_trials']) == 3 and baseline['cleanup']['passed'])
    normal = read('c2-fixed-budget-normal.json')
    enforce = read('c2-fixed-budget-low-enforce.json')
    observe = read('c2-fixed-budget-low-observe.json')
    check('original policy and controlled negative budget outcomes', normal['status'] == 'passed' and normal['data_valid'] and normal['policy_sha256'] == sha(ROOT / 'hack/bench-budgets.json') and enforce['status'] == 'failed' and enforce['data_valid'] and observe['status'] == 'warning' and observe['data_valid'] and 'enforce exit 1; observation exit 0' in (EVIDENCE / 'c2-fixed-bench-negative.log').read_text())
    conformance = read('c2-fixed-engine-conformance-result.json')
    check('real independent Docker/Podman image-only conformance', conformance['status'] == 'passed' and {p['provider']['id'] for p in conformance['providers']} == {'docker', 'podman'})
    cleanup = read('c2-safe-cleanup.json')
    check('owned resources stopped; offline assets and user volumes retained', not cleanup['native_task_services_remaining'] and not cleanup['vm_engine_services']['remaining'] and cleanup['mounts']['offline_file_preserved'] and cleanup['offline_candidate_preserved'] and cleanup['source_bundle_preserved'] and cleanup['user_images_volumes_untouched'] and not read('c2-engine-shutdown.json')['remaining'] and read('c2-mount-cleanup.json')['offline_file_preserved'])
    check('legacy-v5 decoder red/green regression retained', 'unsupported' in (EVIDENCE / 'c2-legacy-v5-red.log').read_text() and 'PASS: TestLegacyV5ReceiptRestoreSQLite' in (EVIDENCE / 'c2-legacy-v5-green.log').read_text() and '[exit code: 0]' in (EVIDENCE / 'c2-legacy-v5-green.log').read_text())

    docs = [ROOT / 'docs/ROADMAP.zh.md', ROOT / 'docs/iterations/README.md', EVIDENCE.parent / 'spec.md', EVIDENCE.parent / 'tasks.md', EVIDENCE / 'c2-acceptance.md']
    for doc in docs:
        for target in re.findall(r'\]\(([^)]+)\)', doc.read_text()):
            if '://' in target or target.startswith('#'):
                continue
            check('document link ' + str(doc.relative_to(ROOT)) + ' -> ' + target, (doc.parent / target.split('#')[0]).exists())
    acceptance = (EVIDENCE / 'c2-acceptance.md').read_text()
    check('F1–F6 trace and final verdict present', all('| F' + str(i) + ' ' in acceptance for i in range(1, 7)) and acceptance.rstrip().endswith('Verdict: DELIVERABLE'))
    check('current delivered statuses and five-round closeout agree', 'FR-C1 已 delivered' in docs[0].read_text() and 'FR-C1](./FR-C1-first-run-recovery/spec.md) `delivered`' in docs[1].read_text() and '> 状态：`delivered`' in docs[2].read_text() and '| 5/5 | 只收口FR-C1完整matrix/Delivery与safe closeout | delivered |' in docs[3].read_text())
    changes = run('git', 'status', '--porcelain=v1', '-z', '--untracked-files=all').split(b'\0')
    inventory = []
    for entry in changes:
        if not entry:
            continue
        status, path = entry[:2].decode(), entry[3:].decode()
        inventory.append({'status': status, 'path': path, 'purpose': purpose(path)})
    (EVIDENCE / 'c2-change-inventory.json').write_text(json.dumps(inventory, ensure_ascii=False, indent=2) + '\n')
    check(f'all changed paths explained ({len(inventory)})', bool(inventory) and len({x['path'] for x in inventory}) == len(inventory))
    diff = subprocess.run(['git', 'diff', '--check'], cwd=ROOT, text=True, capture_output=True)
    check('git diff --check after final document edits [exit code: 0]', diff.returncode == 0 and not diff.stdout and not diff.stderr)
    return {'source_commit': COMMIT, 'main_head': MAIN, 'runtime_source_drift': drift, 'changed_paths': len(inventory), 'result': 'passed', 'exit_code': 0, 'checks': CHECKS, 'scope': 'offline final evidence/worktree/document verification; original full runtime gates retained, no GitHub run claimed'}


if __name__ == '__main__':
    try:
        result = main()
    except Exception as error:
        result = {'result': 'failed', 'exit_code': 1, 'error': str(error), 'checks': CHECKS}
        print('FAIL', error)
    (EVIDENCE / 'c2-final-checks.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(f'Final offline checks: {result["result"]}; {len(CHECKS)} checks')
    print(f'[exit code: {result["exit_code"]}]')
    sys.exit(result['exit_code'])
