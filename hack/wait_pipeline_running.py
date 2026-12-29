"""Resume one fail-closed E2E pipeline without bypassing lifecycle fencing."""

import argparse
import json
import sys
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen


class RuntimeCloseFailed(RuntimeError):
    """A new process is required; pipeline start must keep its lifecycle fence."""


def wait_running(base_url, pipeline, timeout=60, interval=1):
    url = base_url.rstrip('/') + '/api/v2/pipelines/' + quote(pipeline, safe='')
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        remaining = max(0.001, deadline - time.monotonic())
        with urlopen(url, timeout=min(10, remaining)) as response:
            last = json.load(response)
        status = last['status']
        if status == 'running':
            return
        if status not in ('failed', 'stopped'):
            raise RuntimeError(f'Unexpected pipeline state: {last}')
        if last.get('stats', {}).get('last_error_code') == 'runtime_close_failed':
            raise RuntimeCloseFailed(f'Pipeline {pipeline} requires process restart; '
                                     f'retain checkpoint and DLQ: {last}')
        try:
            remaining = max(0.001, deadline - time.monotonic())
            with urlopen(Request(url + '/start', method='POST'),
                         timeout=min(10, remaining)) as response:
                last = json.load(response)
        except HTTPError as error:
            body = error.read().decode('utf-8')
            if error.code != 409 or json.loads(body).get('code') != 'pipeline_stopping':
                raise RuntimeError(f'Pipeline start HTTP {error.code}: {body}') from error
            last = json.loads(body)
            print('Waiting for previous pipeline generation to stop', flush=True)
        time.sleep(min(interval, max(0, deadline - time.monotonic())))
    raise TimeoutError(f'Pipeline {pipeline} did not reach running: {last}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('base_url')
    parser.add_argument('pipeline')
    parser.add_argument('--timeout', type=float, default=60)
    args = parser.parse_args()
    try:
        wait_running(args.base_url, args.pipeline, args.timeout)
    except RuntimeCloseFailed as error:
        print(error, file=sys.stderr)
        sys.exit(3)
