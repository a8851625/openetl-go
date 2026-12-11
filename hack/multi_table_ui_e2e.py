#!/usr/bin/env python3
"""Owned complete-app multi-table UI/API/data checks; never compiles a substitute."""
import argparse
import hashlib
import json
from pathlib import Path
import time
import traceback
from urllib.parse import urlencode

from first_sync_smoke import PIPELINE, ROOT, digest_rows
from first_sync_ui_e2e import FirstSyncUI

SOURCE, SINK, NAME = 'it11-source', 'it11-sink', 'it11-three-tables'
TABLES = {
    'orders': ('order_id', 'amount_cents', 'note'),
    'order_items': ('item_id', 'order_id', 'quantity'),
    'users': ('user_id', 'name'),
}


class MultiTableUI(FirstSyncUI):
    def __init__(self, cli, image, out, phase):
        super().__init__(cli, image, out, phase)
        self.receipt.update(format='openetl-multi-table-ui/v1', phase=phase,
                            scope='complete-app standalone/sqlite mysql_snapshot_cdc->clickhouse-http multi-table')

    def prepare(self):
        super().prepare()
        # Only the owned fixture administrator creates restricted accounts/roles.
        # Production Compose and the application's execution contract are unchanged.
        if self.phase != 'selection':
            self.model['services']['clickhouse'].setdefault('environment', {})['CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT'] = '1'
            self.receipt['fixture_admin_for_permission_negatives'] = True
            self.save_model()

    def rows(self, table, target=False):
        fields = TABLES[table]
        if target:
            result = self.target('SELECT ' + ','.join(fields) + ' FROM dzh3136_go.' + table +
                                 '_synced FINAL WHERE _is_deleted=0 ORDER BY ' + fields[0] +
                                 ' SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow')
        else:
            args = ','.join("'" + field + "'," + field for field in fields)
            result = self.source('SELECT JSON_OBJECT(' + args + ') FROM it11_source.' + table + ' ORDER BY ' + fields[0])
        return [json.loads(row) for row in result.stdout.strip().splitlines() if row.strip()]

    def match(self, table, label):
        expected = self.rows(table)
        def probe():
            actual = self.rows(table, True)
            self.receipt.setdefault('table_observations', {})[table] = {
                'source_rows': len(expected), 'target_rows': len(actual),
                'source_sha256': digest_rows(expected), 'target_sha256': digest_rows(actual),
            }
            return {'rows': actual} if actual == expected else None
        actual = self.wait(label, probe)['rows']
        self.check(label, actual == expected, table=table, rows=len(actual), rows_sha256=digest_rows(actual))

    def catalog(self):
        fixture = ROOT / 'testdata/multi-table/mysql/01-init.sql'
        self.source(fixture.read_text())
        self.source("GRANT SELECT ON it11_source.* TO 'etl'@'%';")
        self.receipt['source_fixture_sha256'] = hashlib.sha256(fixture.read_bytes()).hexdigest()
        self.http('POST', 'connections', {'name': SOURCE, 'kind': 'source', 'type': 'mysql_snapshot_cdc',
            'config': {'host': 'mysql', 'port': 3306, 'user': 'etl', 'password': self.source_password, 'database': 'it11_source'}})
        self.http('POST', 'connections', {'name': SINK, 'kind': 'sink', 'type': 'clickhouse',
            'config': {'host': 'clickhouse', 'port': 8123, 'protocol': 'http', 'user': 'default',
                       'password': self.ch_password, 'database': 'dzh3136_go'}})

    def selection(self):
        self.browser_started = True
        self.browser('open', self.url + '/#/settings')
        self.browser('localstorage-set', 'etl_lang', 'en')
        self.browser('reload')
        self.ui('actual_token_login_and_existing_wizard',
            "await page.getByTestId('settings-token-input').fill(" + json.dumps(self.token) + ");\n"
            "await page.getByTestId('settings-remember-token').check();\n"
            "await page.getByRole('button',{name:'Save Token',exact:true}).click();\n"
            "await page.goto(" + json.dumps(self.url + '/#/pipelines/new?step=scenario') + ");\n"
            "await page.getByTestId('wizard-pipeline-name').fill('" + NAME + "');\n"
            "await page.getByTestId('wizard-step-source').click();\n"
            "await page.getByTestId('wizard-source-connection').selectOption('" + SOURCE + "');\n"
            "await page.getByTestId('source-intro-database').selectOption('it11_source');\n"
            "await page.getByTestId('source-multi-picker-toggle').click();")
        for table in TABLES:
            self.ui('select_real_table_' + table,
                    "await page.getByTestId('source-multi-table-" + table + "').check();")
        self.ui('default_multi_selection_does_not_require_raw_key_map',
                "if (await page.locator('[data-field-path=\"source.config.pk_columns\"]').count()) throw new Error('raw key map exposed in default path');")
        self.browser('screenshot', '--filename', str(self.out / 'selection.png'))
        self.ui('saved_sink_connection_and_empty_transforms',
            "await page.getByTestId('wizard-step-sink').click();\n"
            "await page.getByTestId('wizard-sink-connection').selectOption('" + SINK + "');\n"
            "await page.getByTestId('sink-context').waitFor();\n"
            "await page.getByTestId('wizard-step-transform').click();")
        spec = self.wizard_spec()
        self.selected_spec = json.loads(json.dumps(spec))
        self.spec_file('selected-three-table-spec', spec)
        source, sink = spec['source']['config'], spec['sink']['config']
        self.check('three_real_tables_and_distinct_primary_keys',
            set(source['tables']) == set(TABLES) and all(source['pk_columns'][table] == fields[0] for table, fields in TABLES.items())
            and not source.get('pk_column') and not source.get('table'))
        self.check('one_normal_spec_per_table_target_metadata_keys',
            spec['transforms'] == [] and spec['source']['connection'] == SOURCE and spec['sink']['connection'] == SINK
            and sink.get('table_template') == '{table}_synced' and sink.get('pk_columns_from_metadata') is True
            and not sink.get('table') and sink.get('version_mode') == 'source_order', sink_config=sink)
        self.browser('reload')
        restored = self.wizard_spec()
        self.check('multi_table_draft_survives_reload', restored == spec)
        self.ui('selection_can_remove_and_restore_one_table',
            "await page.getByTestId('wizard-step-source').click();\n"
            "await page.getByTestId('source-multi-table-users').uncheck();\n"
            "await page.getByTestId('source-multi-table-users').check();")
        self.check('selection_edit_keeps_each_primary_key', self.wizard_spec()['source']['config']['pk_columns'] == source['pk_columns'])
        preflight = self.validate('actual_multitable_runtime_preflight', self.wizard_spec(), True)
        if self.phase != 'selection':
            rows = preflight['preflight']['tables']
            self.check('three_concrete_preflight_targets_keys_snapshot_and_ddl', len(rows) == 3 and all(
                row['status'] == 'passed' and row['schema_status'] == 'auto_create'
                and row['target_table'] == 'dzh3136_go.' + row['source_table'].split('.')[-1] + '_synced'
                and row['sink_keys'] == [TABLES[row['source_table'].split('.')[-1]][0]]
                and row['snapshot']['kind'] == 'numeric' and row['ddl_preview']['statements']
                for row in rows))
            (self.out / 'table-preflight.json').write_text(json.dumps(preflight, indent=2))
        self.ui('create_and_start_without_json_yaml',
            "await page.getByTestId('wizard-step-safety').click();\n"
            "await page.getByTestId('wizard-validate').click();\n"
            "await page.getByTestId('wizard-preflight-result').waitFor();\n"
            "await page.getByTestId('wizard-step-confirm').click();\n"
            "await page.getByTestId('wizard-create-start').click();")
        pipeline = self.wait('running multitable pipeline', lambda: row if (row := self.pipeline_named(NAME)) and row.get('status') == 'running' else None)
        self.pipeline_id = pipeline['id']
        self.receipt['pipeline_id'] = self.pipeline_id
        for table in TABLES:
            self.match(table, 'initial_snapshot_' + table)
        absent = self.target("SELECT count() FROM system.tables WHERE database='dzh3136_go' AND name='ignored_synced'").stdout.strip()
        self.check('unselected_table_not_created_or_synced', absent == '0')
        self.source("INSERT INTO it11_source.orders VALUES (101,10100,'new-order'); UPDATE it11_source.orders SET note='changed-order' WHERE order_id=1; DELETE FROM it11_source.orders WHERE order_id=2;"
                    "INSERT INTO it11_source.order_items VALUES (51,1,3); UPDATE it11_source.order_items SET quantity=7 WHERE item_id=1; DELETE FROM it11_source.order_items WHERE item_id=2;"
                    "INSERT INTO it11_source.users VALUES (21,'new-user'); UPDATE it11_source.users SET name='changed-user' WHERE user_id=1; DELETE FROM it11_source.users WHERE user_id=2;")
        for table in TABLES:
            self.match(table, 'insert_update_delete_' + table)
        self.ui('created_pipeline_id_route', "await page.getByTestId('pipeline-detail-page').waitFor();\n"
                "if (await page.getByTestId('pipeline-detail-page').getAttribute('data-pipeline-key') !== " + json.dumps(self.pipeline_id) + ") throw new Error('wrong pipeline ID');")
        # Advanced editing is tested separately from the no-code creation path.
        advanced = json.loads(json.dumps(spec))
        advanced['name'] = 'it11-advanced-draft'
        advanced['source']['config']['limit'] = 777
        advanced['source']['config']['pk_columns']['future'] = 'future_key'
        advanced['source']['config']['cdc_on_binlog_purged'] = 'resnapshot'
        advanced['source']['config']['no_pk_snapshot'] = 'hash'
        advanced['sink']['config']['table_template'] = 'custom_{table}'
        advanced['sink']['config']['async_insert'] = True
        advanced['sink']['config']['async_insert_wait'] = True
        advanced['retry']['max_attempts'] = 5
        self.browser('goto', self.url + '/#/pipelines/new?step=scenario')
        self.apply_yaml(advanced, 'apply_existing_advanced_spec')
        self.ui('editing_selection_preserves_explicit_target_and_keys',
            "await page.getByTestId('wizard-step-source').click();\n"
            "await page.getByTestId('wizard-source-connection').selectOption('" + SOURCE + "');\n"
            "await page.getByTestId('source-intro-database').selectOption('it11_source');\n"
            "await page.getByTestId('source-multi-table-users').uncheck();\n"
            "await page.getByTestId('source-multi-table-users').check();")
        preserved = self.wizard_spec()
        self.check('advanced_fields_and_explicit_routing_survive_selection',
            preserved['source']['config']['limit'] == 777 and preserved['source']['config']['pk_columns']['future'] == 'future_key'
            and preserved['source']['config']['cdc_on_binlog_purged'] == 'resnapshot'
            and preserved['source']['config']['no_pk_snapshot'] == 'hash'
            and preserved['sink']['config']['async_insert'] is True and preserved['sink']['config']['async_insert_wait'] is True
            and preserved['sink']['config']['table_template'] == 'custom_{table}' and preserved['retry']['max_attempts'] == 5)

    def preflight(self):
        def variant():
            spec = json.loads(json.dumps(self.selected_spec))
            spec['name'] = 'it11-preflight-only'
            return spec

        spec = variant()
        spec['sink']['config']['table_template'] = 'one_target'
        collision = self.validate('actual_target_collision_blocks', spec, False, 'table-target-collision')
        self.check('collision_is_per_table', all(row['status'] == 'blocked' for row in collision['preflight']['tables']))
        self.source('CREATE TABLE it11_source.no_key (value VARCHAR(120)); INSERT INTO it11_source.no_key VALUES (\'history\');')
        spec = variant()
        spec['source']['config']['tables'] = ['orders', 'no_key']
        no_key = self.validate('missing_primary_key_blocks_history_skip', spec, False, 'snapshot-table-key')
        self.check('missing_key_does_not_hide_valid_table', any(row['source_table'].endswith('.no_key') and row['status'] == 'blocked' for row in no_key['preflight']['tables']) and any(row['source_table'].endswith('.orders') and row['status'] == 'passed' for row in no_key['preflight']['tables']))
        self.source("CREATE USER 'it11_read_limited'@'%' IDENTIFIED BY '" + self.source_password + "'; GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD ON *.* TO 'it11_read_limited'@'%'; GRANT SELECT ON it11_source.orders TO 'it11_read_limited'@'%'; GRANT SELECT ON it11_source.order_items TO 'it11_read_limited'@'%';")
        self.http('POST', 'connections', {'name': 'it11-restricted-source', 'kind': 'source', 'type': 'mysql_snapshot_cdc', 'config': {'host': 'mysql', 'port': 3306, 'database': 'it11_source', 'user': 'it11_read_limited', 'password': self.source_password}})
        spec = variant(); spec['source']['connection'] = 'it11-restricted-source'
        denied = self.validate('actual_source_select_permission_blocks', spec, False, 'source-table-read')
        self.check('source_permission_failure_identifies_users', any(row['source_table'].endswith('.users') and row['status'] == 'blocked' for row in denied['preflight']['tables']))
        self.target('CREATE TABLE dzh3136_go.incompatible_users (user_id UInt64, name Nullable(String), _version Int64, _is_deleted UInt8) ENGINE=ReplacingMergeTree(_version,_is_deleted) ORDER BY user_id')
        spec = variant(); spec['sink']['config']['table_template'] = 'incompatible_{table}'
        incompatible = self.validate('actual_old_target_version_blocks', spec, False, 'sink-target-contract')
        self.check('old_target_failure_identifies_only_users', all(row['status'] == ('blocked' if row['source_table'].endswith('.users') else 'passed') for row in incompatible['preflight']['tables']))
        self.target('CREATE TABLE dzh3136_go.wrong_users (user_id UInt64, name Nullable(String), _version UInt64, _is_deleted UInt8) ENGINE=ReplacingMergeTree(_version,_is_deleted) ORDER BY _version')
        spec = variant(); spec['sink']['config']['table_template'] = 'wrong_{table}'
        self.validate('actual_wrong_target_sorting_key_blocks', spec, False, 'ORDER BY')
        for statement in [
            "CREATE USER it11_write_limited IDENTIFIED WITH plaintext_password BY '" + self.ch_password + "'",
            'GRANT SELECT, INSERT ON dzh3136_go.* TO it11_write_limited',
            'REVOKE INSERT ON dzh3136_go.users_synced FROM it11_write_limited',
            'CREATE ROLE it11_writer',
            'GRANT INSERT ON dzh3136_go.orders_synced TO it11_writer',
            'GRANT INSERT ON dzh3136_go.order_items_synced TO it11_writer',
            'GRANT it11_writer TO it11_write_limited',
        ]:
            self.target(statement)
        self.http('POST', 'connections', {'name': 'it11-restricted-sink', 'kind': 'sink', 'type': 'clickhouse', 'config': {'host': 'clickhouse', 'port': 8123, 'protocol': 'http', 'database': 'dzh3136_go', 'user': 'it11_write_limited', 'password': self.ch_password}})
        spec = variant(); spec['sink']['connection'] = 'it11-restricted-sink'
        self.validate('actual_target_insert_permission_blocks', spec, False, 'missing INSERT')
        self.target('GRANT INSERT ON dzh3136_go.users_synced TO it11_writer')
        inherited = self.validate('enabled_role_grant_restores_write_permission', spec, True)
        self.check('role_union_checks_each_table', all(row['status'] == 'passed' for row in inherited['preflight']['tables']))
        spec['sink']['config']['table_template'] = 'denied_{table}'
        self.validate('actual_target_create_permission_blocks', spec, False, 'missing CREATE TABLE')
        # Stop only the owned pipeline before making its owned target unavailable.
        self.http('POST', 'pipelines/' + self.pipeline_id + '/stop')
        self.compose('stop', 'clickhouse')
        outage = self.validate('unreachable_target_preserves_warning_contract', variant(), True, 'sink-reachable')
        self.check('unreachable_tables_remain_unknown', all(row['status'] == 'unknown' and row['schema_status'] == 'unknown' for row in outage['preflight']['tables']))
        self.compose('start', 'clickhouse')
        self.wait('owned clickhouse restart', lambda: self.target('SELECT 1', check=False).returncode == 0)
        # UI renders backend rows; it does not validate a synthetic single-table spec.
        self.browser('goto', self.url + '/#/pipelines/new?step=scenario')
        self.apply_yaml(variant(), 'restore_real_multi_table_spec_for_preflight_ui')
        self.ui('actual_per_table_preflight_ui', "await page.getByTestId('wizard-validate').click();\n"
            "await page.getByTestId('wizard-table-preflight').waitFor();\n"
            "for (const table of ['orders','order_items','users']) { const row=page.getByTestId('preflight-table-it11_source.'+table); await row.waitFor(); if (await row.getAttribute('data-status')!=='passed') throw new Error('table not checked: '+table); }\n"
            "await page.getByTestId('wizard-table-preflight').scrollIntoViewIfNeeded();")
        self.browser('screenshot', '--filename', str(self.out / 'preflight.png'))
        self.check('preflight_does_not_create_pipeline', self.pipeline_named('it11-preflight-only') is None)
        absent = self.target("SELECT count() FROM system.tables WHERE database='dzh3136_go' AND (name='one_target' OR name LIKE 'denied_%' OR name='incompatible_orders' OR name='wrong_orders')").stdout.strip()
        self.check('preflight_does_not_execute_ddl', absent == '0')

    def reconcile_multi(self, label, tables, ui=True):
        if ui:
            report = self.ui(label + '_request',
                "const [response] = await Promise.all([page.waitForResponse(res => res.request().method()==='POST' && res.url().includes('/pipelines/" + self.pipeline_id + "/reconcile')),page.getByTestId('integrity-run').click()]);\n"
                "if (response.status()!==200) throw new Error(await response.text()); return JSON.stringify(await response.json());", data=True)
        else:
            _, report = self.http('POST', 'pipelines/' + self.pipeline_id + '/reconcile', {'tables': tables, 'deep': True})
        if any(secret in json.dumps(report) for secret in self.secrets):
            raise RuntimeError('reconcile exposed a fixture credential')
        self.check(label + '_same_id_and_exact_tables', report['pipeline_id'] == self.pipeline_id and
                   {row['source_table'] for row in report['tables']} == set(tables) and len(report['tables']) == len(tables))
        (self.out / (label + '.json')).write_text(json.dumps(report, indent=2))
        return report

    def insert_multi_row(self, table, key, label):
        status = self.source('SHOW MASTER STATUS').stdout.strip().split('\t')
        values = {'orders': f"({key},{key * 100},'{label}-orders')", 'order_items': f'({key},1,7)', 'users': f"({key},'{label}-users')"}
        self.source('INSERT INTO it11_source.' + table + ' VALUES ' + values[table])
        return {'phase': 'cdc', 'file': status[0], 'pos': int(status[1])}

    def recovery(self):
        self.http('POST', 'pipelines/' + self.pipeline_id + '/stop')
        spec = json.loads(json.dumps(self.selected_spec))
        spec.update(batch_size=1, checkpoint_interval_sec=1, flush_interval_ms=100,
                    retry={'max_attempts': 1, 'initial_interval_ms': 100, 'max_interval_ms': 100},
                    circuit_breaker={'max_failures': 1, 'window_sec': 60, 'cooldown_sec': 2})
        self.http('PUT', 'pipelines', {'id': self.pipeline_id, 'spec': spec, 'reset_checkpoint': False})
        self.http('POST', 'pipelines/' + self.pipeline_id + '/start')
        self.start_sqlite_client()
        self.target('ALTER TABLE dzh3136_go.users_synced ADD CONSTRAINT it11_user_fault CHECK user_id!=201')
        for table in TABLES:
            self.insert_multi_row(table, 201, 'table-fault')
        one = self.wait('users-only durable fault', lambda: rows if len(rows := self.dlq_rows()) == 1 else None)
        self.check('one_table_fault_keeps_users_identity', one[0]['record']['metadata']['table'] == 'users' and one[0]['record']['data']['user_id'] == 201)
        for table in ('orders', 'order_items'):
            self.match(table, 'other_table_continues_during_users_fault_' + table)
        self.target('ALTER TABLE dzh3136_go.users_synced DROP CONSTRAINT it11_user_fault')
        self.set_clickhouse_reachable(False)
        for table in TABLES:
            self.insert_multi_row(table, 202, 'mixed-outage')
        before = self.wait('four mixed-identity DLQ rows', lambda: rows if len(rows := self.dlq_rows()) == 4 else None)
        self.http('POST', 'pipelines/' + self.pipeline_id + '/stop')
        self.set_clickhouse_reachable(True)
        self.wait('mixed recovery target reachable', lambda: self.target('SELECT 1', check=False).returncode == 0)
        identities = [(row['record']['metadata']['table'], row['record']['data'][TABLES[row['record']['metadata']['table']][0]]) for row in before]
        self.check('mixed_dlq_has_exact_table_and_key_identity', sorted(identities) == sorted([('users', 201), ('orders', 202), ('order_items', 202), ('users', 202)]), identities=identities)
        query = urlencode({'pipeline_id': self.pipeline_id, 'connection_name': SINK})
        self.browser('goto', self.url + '/#/dlq?' + query)
        targets_before = {table: self.rows(table, True) for table in TABLES}
        self.ui('mixed_identity_real_dry_run',
            "await page.getByRole('button',{name:'Open replay confirm',exact:true}).click();\n"
            "await page.getByTestId('dlq-dry-run').click(); await page.getByTestId('dlq-replay-result').waitFor();\n"
            "if ((await page.getByTestId('dlq-result-completed').innerText())!=='4') throw new Error('wrong eligibility');\n"
            "if (!(await page.getByTestId('dlq-replay-result').innerText()).includes('no data was written')) throw new Error('preview claims writes');")
        self.check('mixed_dry_run_writes_no_data_and_deletes_no_dlq', before == self.dlq_rows() and all(self.rows(table, True) == rows for table, rows in targets_before.items()))
        self.target('ALTER TABLE dzh3136_go.users_synced ADD CONSTRAINT it11_replay_fault CHECK user_id!=202')
        partial = self.ui_replay('mixed_partial_replay')
        remaining = self.dlq_rows()
        self.check('mixed_partial_replay_has_real_completed_prefix_and_remaining', partial['status'] >= 400 and partial['body']['replayed'] == 3 and len(remaining) == 1 and remaining[0]['record']['metadata']['table'] == 'users' and remaining[0]['record']['data']['user_id'] == 202)
        self.ui('mixed_partial_outcome_reports_real_backlog',
            "await page.getByTestId('dlq-result-error').waitFor();\n"
            "if ((await page.getByTestId('dlq-result-completed').innerText())!=='3' || (await page.getByTestId('dlq-result-remaining').innerText())!=='1') throw new Error('partial counts invented');")
        self.target('ALTER TABLE dzh3136_go.users_synced DROP CONSTRAINT it11_replay_fault')
        final = self.ui_replay('mixed_final_replay')
        self.check('mixed_replay_drains_real_remaining_record', final['status'] == 200 and final['body']['replayed'] == 1 and self.dlq_rows() == [])
        for table in TABLES:
            self.match(table, 'mixed_replay_returns_each_record_to_its_target_' + table)
        self.http('POST', 'pipelines/' + self.pipeline_id + '/start')
        self.browser('goto', self.url + '/#/pipelines/' + self.pipeline_id + '/integrity')
        self.ui('resync_running_task_is_disabled_and_shared_impact_visible',
            "await page.getByTestId('integrity-resync-selection').waitFor();\n"
            "await page.getByTestId('integrity-resync-select-users').check();\n"
            "if (!(await page.getByTestId('integrity-resync').isDisabled())) throw new Error('running resync enabled');\n"
            "for (const table of ['orders','order_items','users']) if (!(await page.getByTestId('integrity-resync-shared-impact').innerText()).includes(table)) throw new Error('pause impact missing');")
        self.http('POST', 'pipelines/' + self.pipeline_id + '/resync', {'tables': ['users']}, expected=409)
        self.check('backend_resync_requires_quiescent_whole_pipeline', True)
        self.http('POST', 'pipelines/' + self.pipeline_id + '/stop')
        self.target('ALTER TABLE dzh3136_go.users_synced DELETE WHERE user_id=3 SETTINGS mutations_sync=2')
        preserved = {table: self.rows(table, True) for table in ('orders', 'order_items')}
        checkpoint_before = self.checkpoint()
        self.browser('reload')
        self.ui('confirm_only_users_resync_with_other_table_pause',
            "await page.getByTestId('integrity-resync-selection').waitFor(); await page.getByTestId('integrity-resync-select-users').check();\n"
            "await page.getByTestId('integrity-resync').click(); await page.getByTestId('confirm-dialog').waitFor();\n"
            "for (const table of ['orders','order_items','users']) if (!(await page.getByTestId('confirm-dialog').innerText()).includes(table)) throw new Error('shared pause missing in confirmation');")
        resync = self.ui('selected_table_resync_request',
            "const response=page.waitForResponse(res=>res.request().method()==='POST' && res.url().includes('/pipelines/" + self.pipeline_id + "/resync'));\n"
            "await page.getByTestId('confirm-dialog-confirm').click(); const result=await response; if(result.status()!==200) throw new Error(await result.text()); return JSON.stringify(await result.json());", data=True)
        old = checkpoint_before['position'].get('source', checkpoint_before['position'])
        new_cp = self.checkpoint()['position']; new = new_cp.get('source', new_cp)
        self.check('resync_preserves_other_table_data_and_shared_anchor', resync['tables'] == ['users'] and old['file'] == new['file'] and old['pos'] == new['pos'] and new['phase'] == 'snapshot' and all(self.rows(table, True) == rows for table, rows in preserved.items()) and all(new.get('last_ids', {}).get(table) == old.get('last_ids', {}).get(table) for table in ('orders', 'order_items')))
        self.source("UPDATE it11_source.orders SET note='paused-order-current' WHERE order_id=1; INSERT INTO it11_source.order_items VALUES (203,1,9);")
        self.http('POST', 'pipelines/' + self.pipeline_id + '/start')
        for table in TABLES:
            self.match(table, 'selected_resync_recovers_table_and_paused_changes_' + table)
        # Acknowledgement/crash and persistence failure use the actual SQL store.
        marker = self.insert_multi_row('users', 250, 'durable-marker')
        self.match('users', 'normal_cdc_before_crash_gate')
        self.wait_checkpoint_position(marker, 'multi_normal_cdc_boundary_committed')
        self.hold_checkpoint_writes()
        try:
            before_crash = self.checkpoint_position()
            # Emit all three tables in one source transaction so this exercises
            # one acknowledged batch before its checkpoint. Separate remote
            # commands can let the checkpoint timer fail closed after table 1,
            # correctly stopping the runner before table 3 is written.
            status = self.source('SHOW MASTER STATUS').stdout.strip().split('\t')
            last = {'phase': 'cdc', 'file': status[0], 'pos': int(status[1])}
            self.source("START TRANSACTION; INSERT INTO it11_source.orders VALUES (301,30100,'acked-before-checkpoint-orders'); INSERT INTO it11_source.order_items VALUES (301,1,7); INSERT INTO it11_source.users VALUES (301,'acked-before-checkpoint-users'); COMMIT;")
            for table in TABLES:
                self.match(table, 'sink_acked_before_checkpoint_' + table)
            self.check('multi_sink_ack_precedes_checkpoint_commit', self.checkpoint_position() == before_crash and last != before_crash)
            self.command([self.cli, 'kill', '--signal', 'KILL', self.project + '-etl'])
        finally:
            self.release_checkpoint_writes()
        self.compose('start', 'etl'); self.wait_ready(NAME)
        for table in TABLES:
            self.match(table, 'multi_ack_checkpoint_crash_replay_no_loss_' + table)
        self.wait_checkpoint_position(last, 'multi_crash_replayed_boundary_committed')
        before_failed = self.checkpoint_position()
        self.sqlite("CREATE TRIGGER it11_dlq_failure BEFORE INSERT ON dead_letters BEGIN SELECT RAISE(FAIL,'controlled IT11 DLQ persistence failure'); END;")
        self.set_clickhouse_reachable(False)
        for table in TABLES:
            failed = self.insert_multi_row(table, 401, 'undurable-failure')
        self.wait('multi durable DLQ failure observed', lambda: any(self.pipeline_id in line and 'DLQ write FAILED' in line for line in self.command([self.cli, 'logs', self.project + '-etl'], check=False).stdout.splitlines()))
        self.check('multi_dlq_save_failure_cannot_advance_checkpoint', self.checkpoint_position() == before_failed and failed != before_failed and not self.dlq_rows())
        self.command([self.cli, 'kill', '--signal', 'KILL', self.project + '-etl'])
        self.sqlite('DROP TRIGGER it11_dlq_failure'); self.set_clickhouse_reachable(True)
        self.compose('start', 'etl'); self.wait_ready(NAME)
        for table in TABLES:
            self.match(table, 'multi_undurable_failure_restart_no_loss_' + table)
        self.wait_checkpoint_position(failed, 'multi_undurable_source_replay_boundary_committed')
        self.recovery_overflow()
        self.http('POST', 'pipelines/' + self.pipeline_id + '/stop')
        self.http('POST', 'pipelines/' + self.pipeline_id + '/checkpoint/reset')
        self.http('POST', 'pipelines/' + self.pipeline_id + '/start')
        for table in TABLES:
            self.match(table, 'multi_checkpoint_reset_replay_absorbed_' + table)
        report = self.reconcile_multi('multi_final_current_data_after_all_recovery', list(TABLES), ui=False)
        self.check('multi_final_current_content_matches_after_recovery', all(row['verdict'] == 'match' and row['content_compared'] for row in report['tables']) and not self.dlq_rows())

    def recovery_overflow(self):
        # PR-2-RR1: actual application/source/target/SQL DLQ, with more
        # failures than the bounded queue. No runtime debug switch is used.
        self.http('POST', 'pipelines/' + self.pipeline_id + '/stop')
        _, stored = self.http('GET', 'pipelines/' + self.pipeline_id + '/spec')
        spec = stored['spec']
        spec.update(batch_size=1200, flush_interval_ms=1500)
        spec['retry'] = {'max_attempts': 1, 'initial_interval_ms': 1, 'max_interval_ms': 1}
        self.http('PUT', 'pipelines', {'id': self.pipeline_id, 'spec': spec, 'reset_checkpoint': False})
        self.http('POST', 'pipelines/' + self.pipeline_id + '/start')
        self.wait_ready(NAME)
        before = self.checkpoint_position()
        self.sqlite("CREATE TRIGGER rr1_dlq_overflow BEFORE INSERT ON dead_letters BEGIN SELECT RAISE(FAIL,'controlled RR1 DLQ outage'); END;")
        self.target('ALTER TABLE dzh3136_go.users_synced ADD CONSTRAINT rr1_overflow CHECK user_id<10000')
        values = ','.join("(%d,'overflow-%d')" % (10000 + i, i) for i in range(1037))
        self.source('INSERT INTO it11_source.users (user_id,name) VALUES ' + values)
        failed = self.wait('1037-record overflow fails actual application', lambda: row if (row := self.pipeline_named(NAME))['status'] == 'failed' and row['stats'].get('last_error_code') == 'dlq_replay_required' else None)
        self.check('rr1_queue_overflow_is_visible_failure', failed['stats']['last_error_code'] == 'dlq_replay_required', failed_records=failed['stats'].get('records_failed'))
        self.check('rr1_overflow_keeps_original_durable_position', self.checkpoint_position() == before and not self.dlq_rows())
        self.command([self.cli, 'kill', '--signal', 'KILL', self.project + '-etl'])
        self.sqlite('DROP TRIGGER rr1_dlq_overflow')
        self.target('ALTER TABLE dzh3136_go.users_synced DROP CONSTRAINT rr1_overflow')
        self.compose('start', 'etl')
        self.wait_ready(NAME)
        self.match('users', 'rr1_overflow_restart_recovers_1037_business_keys')
        marker = self.insert_multi_row('users', 12000, 'overflow-recovery-marker')
        self.match('users', 'rr1_overflow_recovery_marker_matches')
        self.wait_checkpoint_position(marker, 'rr1_overflow_replayed_range_is_durable')
        self.check('rr1_overflow_restart_has_no_loss_or_pending_dlq', self.rows('users') == self.rows('users', True) and not self.dlq_rows())

    def verification(self):
        self.http('POST', 'pipelines/' + self.pipeline_id + '/stop')
        route = self.url + '/#/pipelines/' + self.pipeline_id
        self.browser('goto', route + '/integrity')
        self.ui('real_selected_table_context_before_verification',
            "await page.getByTestId('integrity-table-selection').waitFor();\n"
            "await page.getByTestId('integrity-not-verified').waitFor();\n"
            "for (const table of ['orders','order_items','users']) if (!(await page.getByTestId('integrity-select-'+table).isChecked())) throw new Error('missing real selection: '+table);\n"
            "if (await page.getByTestId('pipeline-detail-page').getAttribute('data-pipeline-key')!==" + json.dumps(self.pipeline_id) + ") throw new Error('wrong ID');")
        report = self.reconcile_multi('three_tables_current_content', list(TABLES))
        self.check('each_table_has_common_digest_and_current_final_read', all(
            row['verdict'] == 'match' and row['source_rows'] == row['target_rows'] == len(self.rows(row['source_table']))
            and row['content_compared'] is True and row['source_rows_known'] and row['target_rows_known']
            and row['digest_method'] == 'sha256-prefix64-sum/v1' and row['digest_encoding'] == 'scalar-null-length-utf8-hex/v1'
            and row['comparison_scope'] == 'full_table_digest' and row['target_read_mode'] == 'final_live_rows'
            for row in report['tables']))
        self.ui('three_table_results_are_visible',
            "await page.getByTestId('integrity-report').waitFor();\n"
            "if (await page.getByTestId('integrity-table').count()!==3) throw new Error('not three table results');\n"
            "for (const table of ['orders','order_items','users']) { const row=page.locator('[data-source-table=\"'+table+'\"]'); if (await row.getAttribute('data-content-known')!=='true') throw new Error('unverified table '+table); }\n"
            "await page.getByTestId('integrity-report').scrollIntoViewIfNeeded();")
        self.browser('screenshot', '--filename', str(self.out / 'verification.png'))
        self.ui('empty_selection_disables_run_and_clears_previous_report',
            "for (const table of ['orders','order_items','users']) await page.getByTestId('integrity-select-'+table).uncheck();\n"
            "if (!(await page.getByTestId('integrity-run').isDisabled())) throw new Error('empty selection runs all');\n"
            "if (await page.getByTestId('integrity-report').count()) throw new Error('old report survived selection');\n"
            "await page.getByTestId('integrity-select-users').check();")
        self.target("ALTER TABLE dzh3136_go.users_synced UPDATE name='tampered-user' WHERE user_id=1 SETTINGS mutations_sync=2")
        expected, actual = self.rows('users'), self.rows('users', True)
        self.check('real_same_count_different_content_fixture', len(expected) == len(actual) and expected != actual,
                   source_rows=len(expected), target_rows=len(actual), source_sha256=digest_rows(expected), target_sha256=digest_rows(actual))
        mismatch = self.reconcile_multi('only_users_content_mismatch', ['users'])
        self.check('single_table_content_difference_is_not_count_mismatch', mismatch['tables'][0]['verdict'] == 'content_mismatch' and mismatch['tables'][0]['row_delta'] == 0)
        self.ui('single_selected_table_mismatch_visible',
            "if (await page.getByTestId('integrity-table').count()!==1) throw new Error('filter not applied');\n"
            "if (await page.locator('[data-source-table=\"users\"]').getAttribute('data-verdict')!=='content_mismatch') throw new Error('mismatch hidden');")
        self.ui('choose_count_only_check', "await page.getByTestId('integrity-deep').uncheck();")
        count_only = self.reconcile_multi('count_only_does_not_verify_content', ['users'])
        self.check('count_only_scope_remains_unverified', count_only['tables'][0]['comparison_scope'] == 'count_only' and not count_only['tables'][0].get('content_compared'))
        self.ui('count_only_ui_has_no_verified_content',
            "if ((await page.getByTestId('integrity-verdict').innerText()).includes('Current content digests match')) throw new Error('count-only green');\n"
            "if (await page.locator('[data-source-table=\"users\"]').getAttribute('data-content-known')!=='false') throw new Error('content falsely verified');\n"
            "await page.getByTestId('integrity-deep').check();")
        self.target("ALTER TABLE dzh3136_go.users_synced UPDATE name='changed-user' WHERE user_id=1 SETTINGS mutations_sync=2")
        self.match('users', 'controlled_content_difference_restored')
        self.source('ALTER TABLE it11_source.orders ADD COLUMN unsupported_value FLOAT NOT NULL DEFAULT 0.5')
        self.target('ALTER TABLE dzh3136_go.orders_synced ADD COLUMN unsupported_value Float32 DEFAULT 0.5')
        self.ui('choose_unsupported_orders_and_supported_users', "await page.getByTestId('integrity-select-orders').check();")
        unsupported = self.reconcile_multi('mixed_supported_and_unsupported', ['orders', 'users'])
        by_table = {row['source_table']: row for row in unsupported['tables']}
        self.check('unsupported_type_does_not_certify_other_table_or_whole_task', by_table['orders']['verdict'] == 'unsupported'
                   and not by_table['orders'].get('content_compared') and by_table['users']['verdict'] == 'match' and by_table['users']['content_compared'])
        self.ui('mixed_report_ui_remains_unverified',
            "if ((await page.getByTestId('integrity-verdict').innerText()).includes('Current content digests match')) throw new Error('mixed report certified');\n"
            "if (await page.locator('[data-source-table=\"orders\"]').getAttribute('data-content-known')!=='false') throw new Error('unsupported table verified');")
        self.source('ALTER TABLE it11_source.orders DROP COLUMN unsupported_value')
        self.target('ALTER TABLE dzh3136_go.orders_synced DROP COLUMN unsupported_value')
        self.compose('stop', 'clickhouse')
        self.ui('unreachable_target_clears_old_match_in_ui',
            "await page.getByTestId('integrity-run').click();\n"
            "await page.getByTestId('integrity-error').waitFor({timeout:45000});\n"
            "await page.getByTestId('integrity-freshness').filter({hasText:'Current result unknown'}).waitFor();\n"
            "if (await page.getByTestId('integrity-verdict').getAttribute('data-verdict')!=='error') throw new Error('old match survived failed check');")
        self.compose('start', 'clickhouse')
        self.wait('verification target restart', lambda: self.target('SELECT 1', check=False).returncode == 0)
        self.ui('restore_all_table_selection', "await page.getByTestId('integrity-select-order_items').check();")
        restored = self.reconcile_multi('restored_three_table_content', list(TABLES))
        self.check('all_current_content_restored', all(row['verdict'] == 'match' and row['content_compared'] for row in restored['tables']))
        for table in TABLES:
            self.match(table, 'verification_final_independent_rows_' + table)
        self.browser('reload')
        self.ui('refresh_preserves_id_and_requires_current_verification',
            "await page.getByTestId('integrity-table-selection').waitFor();\n"
            "await page.getByTestId('integrity-freshness').waitFor();\n"
            "if (await page.getByTestId('pipeline-detail-page').getAttribute('data-pipeline-key')!==" + json.dumps(self.pipeline_id) + ") throw new Error('refresh changed ID');\n"
            "if (await page.getByTestId('integrity-table').count()!==3) throw new Error('saved scope lost after refresh');\n"
            "if (!(await page.getByTestId('integrity-freshness').innerText()).includes('Queries on the two sides are not a shared transaction snapshot')) throw new Error('saved result hides query boundary');\n"
            "await page.getByTestId('detail-tab-overview').click(); await page.getByTestId('detail-verify-data').click();")
        self.browser('go-back')
        self.ui('back_preserves_same_pipeline_object', "await page.getByTestId('detail-verification-entry').waitFor(); if (!page.url().includes('/pipelines/" + self.pipeline_id + "/overview')) throw new Error('back changed ID');")
        self.browser('go-forward')
        self.ui('forward_preserves_same_pipeline_object', "await page.getByTestId('integrity-table-selection').waitFor(); if (!page.url().includes('/pipelines/" + self.pipeline_id + "/integrity')) throw new Error('forward changed ID');")
        self.browser('goto', self.url + '/#/pipelines/it11-unknown-task/integrity')
        self.ui('unknown_id_does_not_pick_another_pipeline', "await page.getByTestId('pipeline-detail-not-found').waitFor(); if (await page.getByTestId('integrity-run').count()) throw new Error('wrong task exposed');")
        self.browser('goto', route + '/integrity')
        self.ui('direct_link_resolves_same_id_and_tables', "await page.getByTestId('integrity-table-selection').waitFor(); if (await page.getByTestId('pipeline-detail-page').getAttribute('data-pipeline-key')!==" + json.dumps(self.pipeline_id) + ") throw new Error('direct link changed ID');")
        # Prepare a quiet resumed run to observe the real zero-write counter.
        # Fixture resets/starts use existing operations; the reconcile API is read-only.
        self.http('POST', 'pipelines/' + self.pipeline_id + '/checkpoint/reset')
        self.http('POST', 'pipelines/' + self.pipeline_id + '/start')
        for table in TABLES:
            self.match(table, 'waiting_fixture_resnapshot_' + table)
        before = self.source('SHOW MASTER STATUS').stdout.strip().split('\t')
        self.source("UPDATE it11_source.users SET name='waiting-state-probe' WHERE user_id=1; UPDATE it11_source.users SET name='changed-user' WHERE user_id=1;")
        self.match('users', 'waiting_fixture_cdc_probe_restored')
        status = self.source('SHOW MASTER STATUS').stdout.strip().split('\t')
        expected = {'phase': 'cdc', 'file': status[0], 'pos': int(status[1])}
        # The saved row-event position can precede MySQL's transaction end (XID).
        # Verify the actual pipeline cursor, not equality with the whole server.
        def committed_probe():
            actual = self.checkpoint_position()
            (self.out / 'waiting-fixture-position.json').write_text(json.dumps({'before': {'file': before[0], 'pos': int(before[1])}, 'server': expected, 'committed': actual}, indent=2))
            return actual if actual['file'] == expected['file'] and int(before[1]) < actual['pos'] <= expected['pos'] and self.rows('users', True) == self.rows('users') else None
        committed = self.wait('waiting fixture committed CDC probe', committed_probe)
        self.check('waiting_fixture_has_committed_cdc_boundary', True, committed=committed, server=expected)
        self.compose('restart', 'etl')
        self.wait_ready(NAME)
        observed = self.pipeline_named(NAME)
        self.check('quiet_resumed_run_has_real_zero_write_counter', observed['id'] == self.pipeline_id
                   and observed['status'] == 'running' and observed['stats']['records_written'] == 0,
                   observed_status=observed['status'], records_written=observed['stats']['records_written'])
        self.browser('reload')
        self.ui('waiting_for_this_run_never_claims_existing_content_verified',
            "await page.getByTestId('integrity-waiting-data').waitFor();\n"
            "await page.getByTestId('integrity-not-verified').waitFor();\n"
            "await page.getByTestId('integrity-freshness').filter({hasText:'Historical result'}).waitFor();\n"
            "if (await page.getByTestId('integrity-freshness').getAttribute('data-state')!=='historical') throw new Error('old content claimed current after restart');\n"
            "if (await page.getByTestId('pipeline-detail-page').getAttribute('data-pipeline-key')!==" + json.dumps(self.pipeline_id) + ") throw new Error('resumed task changed ID');")
        quiet = self.reconcile_multi('quiet_resumed_run_current_content', list(TABLES))
        self.check('quiet_resumed_run_verifies_existing_content_with_zero_new_writes', all(row['verdict'] == 'match' and row['content_compared'] for row in quiet['tables']))
        for table in TABLES:
            self.match(table, 'quiet_resumed_run_independent_rows_' + table)

    def run(self):
        self.prepare()
        self.started = True
        self.compose('up', '-d')
        self.wait_ready()
        self.wait_rows(self.source_rows(), 'existing_single_table_demo_baseline')
        self.capture_executable()
        demo = self.pipeline_named(PIPELINE)
        self.http('POST', 'pipelines/' + demo['id'] + '/stop')
        self.catalog()
        self.selection()
        if self.phase in ('preflight', 'all'):
            self.preflight()
        if self.phase in ('verification', 'all'):
            self.verification()
        if self.phase in ('recovery', 'all'):
            self.recovery()
        self.receipt['result'] = 'passed'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--cli', required=True)
    parser.add_argument('--image', required=True)
    parser.add_argument('--out', required=True, type=Path)
    parser.add_argument('--phase', choices=('selection', 'preflight', 'verification', 'recovery', 'all'), default='selection')
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    probe = MultiTableUI(args.cli, args.image, args.out, args.phase)
    try:
        probe.run()
    except Exception as error:
        probe.receipt.update(result='failed', error=probe.safe(error), error_trace=probe.safe(traceback.format_exc()))
        print('ERROR ' + probe.safe(error), flush=True)
        if getattr(probe, 'pipeline_id', None):
            try:
                row = probe.pipeline_named(NAME)
                diagnostic = {'status': row.get('status'), 'stats': row.get('stats'), 'checkpoint': probe.checkpoint(), 'dlq': probe.dlq_rows()}
                (args.out / 'failure-runtime.json').write_text(probe.safe(json.dumps(diagnostic, indent=2)))
            except Exception:
                pass
        if probe.browser_started:
            try:
                snapshot, _ = probe.browser('snapshot', check=False)
                (args.out / 'failure-snapshot.yaml').write_text(probe.safe(snapshot))
            except Exception:
                pass
    finally:
        probe.close()
    return 0 if probe.receipt.get('result') == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())
