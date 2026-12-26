#!/usr/bin/env python3
"""Real permission/schema failure -> fix -> recheck -> same submission.

Only response timing is intercepted; every API outcome comes from the app.
Uses the existing owned quickstart/first-sync fixture and receipt contract.
"""
import argparse
import copy
import json
from pathlib import Path
import traceback

from first_sync_smoke import PIPELINE
from first_sync_ui_e2e import SOURCE, SINK
from submission_ui_e2e import SubmissionUI


class PreRunChecksUI(SubmissionUI):
    def run(self):
        self.receipt.update(format="openetl-pre-run-checks-ui/v1")
        self.prepare()
        self.started = True
        self.compose("up", "-d")
        self.wait_ready()
        self.wait_rows(self.source_rows(), "baseline_real_snapshot")
        self.capture_executable()
        demo = self.pipeline_named(PIPELINE)
        self.http("POST", "pipelines/" + demo["id"] + "/stop")
        self.setup_catalog()
        self.browser_started = True
        self.browser("open", self.url + "/#/settings")
        self.browser("localstorage-set", "etl_lang", "en")
        self.browser("reload")
        self.ui("real_token_login", "await page.getByTestId('settings-token-input').fill(" + json.dumps(self.token) + ");\n"
                "await page.getByTestId('settings-remember-token').check();\n"
                "await page.getByRole('button',{name:'Save Token',exact:true}).click();")
        name, target = "pre-run-corrected", "pre_run_corrected"
        self.select_task(name, target)
        original = self.wizard_spec()

        # LOCK TABLES leaves the table visible in metadata after SELECT is revoked.
        self.source("REVOKE SELECT ON dzh3136_go.* FROM 'etl'@'%';")
        _, failed = self.http("POST", "specs/validate", {"spec": original}, expected=400)
        self.check("real_select_permission_points_to_table", any(
            issue.get("code") == "source-table-select" and issue.get("field") == "source.config.tables"
            and "orders" in issue.get("message", "") and issue.get("remediation")
            for issue in failed.get("issues", [])))
        self.ui("real_permission_failure_in_wizard", "await page.getByTestId('wizard-step-safety').click();\n"
                "await page.getByTestId('wizard-validate').click();\n"
                "await page.getByTestId('wizard-preflight-result').getByText('source-table-select', {exact:false}).first().waitFor();\n"
                "await page.getByTestId('wizard-step-source').click();\n"
                "const repair=page.getByTestId('source-repair-connection');\n"
                "if ((await repair.getAttribute('href')) !== '#/connections?connection_name=" + SOURCE + "') throw new Error('wrong repair connection');\n"
                "if ((await repair.getAttribute('target')) !== '_blank') throw new Error('draft would be replaced');")
        self.source("GRANT SELECT ON dzh3136_go.* TO 'etl'@'%';")
        self.ui("reload_preserves_selected_task", "await page.getByTestId('source-refresh-context').click();\n"
                "await page.getByTestId('source-intro-table').waitFor();\n"
                "await page.getByTestId('wizard-step-safety').click();\n"
                "await page.getByTestId('wizard-validate').click();\n"
                "await page.getByTestId('wizard-check-boundary').waitFor();")
        self.check("correction_keeps_connections_tables_mapping_runtime", self.wizard_spec() == original)

        self.ui("editing_invalidates_old_check", "await page.getByTestId('wizard-batch-size').fill('37');\n"
                "await page.getByTestId('wizard-preflight-result').waitFor({state:'hidden'});\n"
                "await page.getByTestId('wizard-validate').click();\n"
                "await page.getByTestId('wizard-check-boundary').waitFor();")

        # Fetch a genuine check, then delay its response while the draft changes.
        self.ui("delay_real_validation_response", """
page.__releaseCheck = null;
await page.route('**/api/v2/specs/validate', async route => {
  const response = await route.fetch();
  await new Promise(resolve => { page.__releaseCheck = resolve; });
  await route.fulfill({response});
});
await page.getByTestId('wizard-validate').click();
// The route callback and its release signal live in the Playwright host.
const deadline = Date.now() + 15000;
while (!page.__releaseCheck) {
  if (Date.now() > deadline) throw new Error('real validation response not fetched');
  await page.waitForTimeout(50);
}
await page.getByTestId('wizard-batch-size').fill('38');
page.__releaseCheck();
await page.waitForFunction(() => !document.querySelector('[data-testid="wizard-validate"]').disabled);
if (await page.getByTestId('wizard-preflight-result').count()) throw new Error('stale response restored');
await page.unrouteAll({behavior:'wait'});
""")
        # A real old target contract reached through the configured table mapping.
        current = self.wizard_spec()
        self.target("CREATE TABLE dzh3136_go.pre_run_bad_schema (id Int64, revision Int32, amount_cents Int64, note Nullable(String), updated_at DateTime, _version UInt32, _is_deleted UInt8) ENGINE=ReplacingMergeTree(_version) ORDER BY id")
        bad = copy.deepcopy(current)
        bad["sink"]["config"]["table"] = "pre_run_bad_schema"
        self.apply_yaml(bad, "mapped_old_target_schema")
        _, mapped = self.http("POST", "specs/validate", {"spec": bad}, expected=400)
        self.check("real_schema_mapping_error_has_correction", bool(mapped.get("issues")) and any(
            issue.get("remediation") for issue in mapped.get("issues", [])))
        self.apply_yaml(current, "restore_mapping_same_draft")
        self.ui("refresh_keeps_draft_without_old_check", "await page.reload();\n"
                "await page.getByTestId('wizard-step-safety').click();\n"
                "if (await page.getByTestId('wizard-preflight-result').count()) throw new Error('check survived refresh');\n"
                "await page.getByTestId('wizard-validate').click();\n"
                "await page.getByTestId('wizard-check-boundary').waitFor();\n"
                "await page.getByTestId('wizard-step-confirm').click();")
        self.install_fault("lost-create")
        self.ui("corrected_submission_lost_response", "await page.getByTestId('wizard-create-start').click();")
        self.wait_recovery()
        observation = self.observation()
        self.check("corrected_submission_saved_once", len(observation["creates"]) == 1)
        original_id = observation["creates"][0]
        self.browser("reload")
        self.wait_recovery()
        self.ui("resume_corrected_submission", "page.__fr.mode='normal'; await page.getByTestId('wizard-resume-submission').click();")
        task = self.resumed(name, target)
        self.check("corrected_submission_same_receipt_after_refresh", task["id"] == original_id)
        self.receipt["result"] = "passed"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cli", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    probe = PreRunChecksUI(args.cli, args.image, args.out)
    try:
        probe.run()
    except Exception as error:
        probe.receipt.update(result="failed", error=probe.safe(error), error_trace=probe.safe(traceback.format_exc()))
        print("ERROR " + probe.safe(error), flush=True)
    finally:
        probe.close()
    return 0 if probe.receipt.get("result") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
