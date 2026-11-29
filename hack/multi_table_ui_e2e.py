#!/usr/bin/env python3
"""Owned complete-app multi-table UI/API/data checks; never compiles a substitute."""
import argparse
import hashlib
import json
from pathlib import Path
import time
import traceback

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
        if self.phase == 'preflight':
            self.preflight()
        self.receipt['result'] = 'passed'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--cli', required=True)
    parser.add_argument('--image', required=True)
    parser.add_argument('--out', required=True, type=Path)
    parser.add_argument('--phase', choices=('selection', 'preflight'), default='selection')
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    probe = MultiTableUI(args.cli, args.image, args.out, args.phase)
    try:
        probe.run()
    except Exception as error:
        probe.receipt.update(result='failed', error=probe.safe(error), error_trace=probe.safe(traceback.format_exc()))
        print('ERROR ' + probe.safe(error), flush=True)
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
