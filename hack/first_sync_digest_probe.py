#!/usr/bin/env python3
"""Freeze MySQL/ClickHouse scalar digest encoding using real SQL functions."""
import argparse
import json
from pathlib import Path

from first_sync_ui_e2e import FirstSyncUI


FIELDS = ("id", "amount", "note", "updated_at", "day")


def canonical(dialect):
    parts = []
    for name in FIELDS:
        col = "`" + name + "`"
        if dialect == "mysql":
            text = "CAST(" + col + " AS CHAR CHARACTER SET utf8mb4)"
            if name == "updated_at":
                text = "DATE_FORMAT(" + col + ",'%Y-%m-%d %H:%i:%s.%f')"
            elif name == "day":
                text = "DATE_FORMAT(" + col + ",'%Y-%m-%d')"
            parts.append("IF(" + col + " IS NULL,'N;',CONCAT('V',OCTET_LENGTH(" + text + "),':',HEX(" + text + "),';'))")
        else:
            text = "ifNull(toString(" + col + "),'')"
            if name == "amount":
                text = "toDecimalString(" + col + ",2)"
            elif name == "updated_at":
                text = "formatDateTime(toDateTime64(" + col + ",6),'%Y-%m-%d %H:%i:%s.%f','UTC')"
            parts.append("if(isNull(" + col + "),'N;',concat('V',toString(length(" + text + ")),':',hex(" + text + "),';'))")
    return "CONCAT(" + ",".join(parts) + ")"


def prefix(dialect, encoded):
    if dialect == "mysql":
        return "CAST(CONV(SUBSTRING(SHA2(" + encoded + ",256),1,16),16,10) AS DECIMAL(65,0))"
    return "toDecimal256(reinterpretAsUInt64(reverse(substring(SHA256(" + encoded + "),1,8))),0)"


class DigestProbe(FirstSyncUI):
    def verify(self):
        self.receipt["dependencies"] = {
            "mysql": self.source("SELECT VERSION()").stdout.strip(),
            "clickhouse": self.target("SELECT version()").stdout.strip(),
        }
        self.source("CREATE TABLE dzh3136_go.digest_probe (id BIGINT PRIMARY KEY, amount DECIMAL(12,2), note VARCHAR(100), updated_at DATETIME(6), day DATE) CHARACTER SET utf8mb4")
        self.target("CREATE TABLE dzh3136_go.digest_probe (id Int64, amount Nullable(Decimal(12,2)), note Nullable(String), updated_at Nullable(DateTime64(6,'UTC')), day Nullable(Date)) ENGINE=MergeTree ORDER BY id")
        notes = [None, "", "<NULL>", "N;", "a\x01b", "订单😊", "same-prefix:"]
        amounts = ["0.00", "-0.10", "123.40", "9999999999.99", "-12.34", "80.00", "1.01"]
        times = ["2026-11-28 00:00:00.000000", "2026-11-28 00:00:00.123456",
                 "2026-11-28 00:00:00.001000", "2026-11-28 00:00:00.000001",
                 "2026-11-28 00:00:00.999999", "2026-11-28 00:00:00.000010",
                 "2026-11-28 00:00:00.123000"]
        for index, note in enumerate(notes):
            key = index - 3
            src_note = "NULL" if note is None else "CONVERT(UNHEX('" + note.encode().hex() + "') USING utf8mb4)"
            tgt_note = "NULL" if note is None else "unhex('" + note.encode().hex() + "')"
            self.source("INSERT INTO dzh3136_go.digest_probe VALUES(" + str(key) + "," + amounts[index] + "," + src_note + ",'" + times[index] + "','2026-11-28')")
            self.target("INSERT INTO dzh3136_go.digest_probe VALUES(" + str(key) + "," + amounts[index] + "," + tgt_note + ",'" + times[index] + "','2026-11-28')")
        self.source("INSERT INTO dzh3136_go.digest_probe VALUES(7,NULL,NULL,NULL,NULL)")
        self.target("INSERT INTO dzh3136_go.digest_probe VALUES(7,NULL,NULL,NULL,NULL)")
        encoded_source, encoded_target = canonical("mysql"), canonical("clickhouse")
        hash_source = "SHA2(" + encoded_source + ",256)"
        hash_target = "lower(hex(SHA256(" + encoded_target + ")))"
        source_query = ("SELECT JSON_OBJECT('id',CAST(id AS CHAR),'encoded'," + encoded_source +
                        ",'row_hash'," + hash_source + ",'prefix',CAST(" + prefix("mysql", encoded_source) +
                        " AS CHAR)) FROM dzh3136_go.digest_probe ORDER BY id")
        target_query = ("SELECT toString(id) AS id," + encoded_target + " AS encoded," + hash_target +
                        " AS row_hash,toString(" + prefix("clickhouse", encoded_target) +
                        ") AS prefix FROM dzh3136_go.digest_probe ORDER BY id FORMAT JSONEachRow")
        source = sorted([json.loads(line) for line in self.source(source_query).stdout.splitlines()], key=lambda row: int(row["id"]))
        target = sorted([json.loads(line) for line in self.target(target_query).stdout.splitlines()], key=lambda row: int(row["id"]))
        self.receipt["probe_rows"] = {"source": source, "target": target}
        self.receipt["sql"] = {"source": source_query, "target": target_query}
        self.check("canonical_null_string_decimal_datetime_date_and_sha256", source == target, rows=len(source))
        source_sum = self.source("SELECT CAST(SUM(" + prefix("mysql", encoded_source) + ") AS CHAR) FROM dzh3136_go.digest_probe").stdout.strip()
        target_sum = self.target("SELECT toString(sum(" + prefix("clickhouse", encoded_target) + ")) FROM dzh3136_go.digest_probe").stdout.strip()
        self.check("sha256_big_endian_prefix64_decimal_sum", source_sum == target_sum, source_sum=source_sum, target_sum=target_sum)
        self.receipt["encoding"] = "scalar-null-length-utf8-hex/v1"
        self.receipt["aggregate_method"] = "sha256-prefix64-sum/v1"
        self.receipt["row_method"] = "sha256/v1"
        self.receipt["sql"] = {"source": source_query, "target": target_query}
        self.receipt["timezones"] = {
            "mysql_session": self.source("SELECT @@session.time_zone").stdout.strip(),
            "clickhouse": self.target("SELECT timezone()").stdout.strip(),
        }
        rows = self.http("GET", "pipelines")[1]["pipelines"]
        quickstart = next(row for row in rows if row["name"] == "quickstart-orders-live")
        _, current = self.http("POST", "pipelines/" + quickstart["id"] + "/reconcile", {})
        self.receipt["baseline_reconcile"] = {"verdict": current["verdict"], "source_rows": current["tables"][0]["source_rows"], "target_rows": current["tables"][0]["target_rows"]}
        self.check("baseline_incorrect_reconcile_reproduced", current["verdict"] != "match", **self.receipt["baseline_reconcile"])

    def run(self):
        self.prepare()
        self.started = True
        self.compose("up", "-d")
        self.wait_ready()
        self.wait_rows(self.source_rows(), "baseline_actual_100_rows_match")
        self.verify()
        self.receipt["result"] = "passed"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cli", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    probe = DigestProbe(args.cli, args.image, args.out, "probe")
    try:
        probe.run()
    except Exception as error:
        probe.receipt["result"] = "failed"
        probe.receipt["error"] = probe.safe(error)
        print("ERROR " + probe.safe(error), flush=True)
    finally:
        probe.close()
    return 0 if probe.receipt.get("result") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
