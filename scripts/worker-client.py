#!/usr/bin/env python3
"""Riftjack pull worker client. Python standard library only; JSON on stdout."""
import argparse
import base64
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None  # Never forward a worker token to a redirected destination.


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default=os.getenv('RIFTJACK_WORKER_URL', 'http://127.0.0.1:8788'))
    parser.add_argument('--bot', default=os.getenv('RIFTJACK_WORKER_BOT'))
    parser.add_argument('--token-file', default=os.getenv('RIFTJACK_WORKER_TOKEN_FILE'))
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('release-notes', help='Read release notes captured by the running connector at startup')
    wait = sub.add_parser('wait'); wait.add_argument('--seconds', type=int, default=300)
    initiate = sub.add_parser('initiate', help='Queue a background turn in an existing conversation (owner opt-in)')
    initiate.add_argument('task', help='Saved task JSON from the existing conversation; no live lease required')
    initiate.add_argument('--id', required=True, help='Stable request ID; reuse it on retries')
    initiate.add_argument('--text-file', required=True, help='UTF-8 worker note for the background turn')
    for name in ['status', 'renew', 'release', 'reply', 'attachment', 'rooms', 'pending', 'absorb', 'progress', 'signal']:
        cmd = sub.add_parser(name)
        cmd.add_argument('task', help='Task JSON file saved from wait')
        if name == 'reply':
            cmd.add_argument('--text-file', help='UTF-8 reply text')
            cmd.add_argument('--file', action='append', default=[], help='Attach a local file; repeat up to 10 times')
        if name == 'attachment': cmd.add_argument('--output', required=True)
        if name == 'absorb': cmd.add_argument('--task-id', required=True, help='Queued task of this conversation to pull into the running turn')
        if name == 'progress':
            cmd.add_argument('--text-file', required=True, help='UTF-8 intermediate step to post in the room')
            cmd.add_argument('--notice', action='store_true', help='Send as m.notice: a machine status line, not the agent speaking')
            cmd.add_argument('--replace', action='store_true', help='Edit this turn\'s previous status line instead of sending a new message')
        if name == 'signal': cmd.add_argument('--phase', required=True, help='Lifecycle phase; sent_to_model marks the message with 👀')
        if name == 'rooms':
            cmd.add_argument('--request-file', required=True, help='Room operation JSON; send_files uses local path/name entries')
            cmd.add_argument('--output', help='Save a received attachment here (exclusive create)')
    args = parser.parse_args()
    url = urllib.parse.urlsplit(args.url)
    if url.username or url.password or url.query or url.fragment or url.scheme not in ('https', 'http'):
        parser.error('Use an HTTPS base URL, or HTTP on loopback through an SSH tunnel.')
    if url.scheme == 'http' and url.hostname not in ('127.0.0.1', 'localhost', '::1'):
        parser.error('Plain HTTP is allowed only on loopback.')
    if not args.bot or not args.token_file: parser.error('--bot and --token-file are required')
    token = Path(args.token_file).read_text().strip()
    opener = urllib.request.build_opener(NoRedirect())
    endpoint = args.url.rstrip('/') + '/v1/bots/' + urllib.parse.quote(args.bot, safe='') + ('/release-notes' if args.command == 'release-notes' else '/tasks')

    def request(path='', body=None):
        req = urllib.request.Request(endpoint + path,
            data=None if body is None else json.dumps(body).encode(),
            headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'})
        with opener.open(req, timeout=650 if args.command in ('attachment', 'rooms') else 45) as response:
            return json.load(response)

    if args.command == 'release-notes':
        print(json.dumps(request(), ensure_ascii=False)); return
    if args.command == 'wait':
        if args.seconds < 1: parser.error('--seconds must be positive')
        deadline = time.monotonic() + args.seconds
        while time.monotonic() < deadline:
            result = request('?wait=' + str(min(30, max(1, math.ceil(deadline - time.monotonic())))))
            if result.get('task'):
                print(json.dumps(result['task'], ensure_ascii=False)); return
        print(json.dumps({'timeout': True})); return
    task = json.loads(Path(args.task).read_text())
    task_id = urllib.parse.quote(task['id'], safe='')
    body = ({'id': args.id, 'text': Path(args.text_file).read_text(encoding='utf-8')}
            if args.command == 'initiate' else {'lease': task['lease']})
    if args.command == 'reply':
        body['text'] = Path(args.text_file).read_text() if args.text_file else ''
        body['files'] = [{'name': Path(p).name, 'data': base64.b64encode(Path(p).read_bytes()).decode()} for p in args.file]
    if args.command == 'absorb': body['task'] = args.task_id
    if args.command == 'progress':
        body['text'] = Path(args.text_file).read_text(encoding='utf-8')
        if args.notice: body['notice'] = True
        if args.replace: body['replace'] = True
    if args.command == 'signal': body['phase'] = args.phase
    if args.command == 'rooms':
        operation = json.loads(Path(args.request_file).read_text())
        if operation.get('action') == 'receive_attachment' and not args.output:
            parser.error('rooms receive_attachment requires --output')
        if operation.get('action') == 'send_files':
            operation['files'] = [{'name': f.get('name') or Path(f['path']).name,
                                   'data': base64.b64encode(Path(f['path']).read_bytes()).decode()}
                                  for f in operation['files']]
        body['request'] = operation
    path = '/' + task_id + ('' if args.command == 'status' else '/' + args.command)
    result = request(path, None if args.command == 'status' else body)
    if args.command == 'attachment' or (args.command == 'rooms' and args.output and 'file' in result):
        if args.command == 'rooms': result = result['file']
        output = Path(args.output)
        with output.open('xb') as file:
            os.chmod(output, 0o600)
            file.write(base64.b64decode(result['data'], validate=True))
        result = {'saved': str(output), 'name': result['name'], 'mimetype': result['mimetype'],
                  **({'transcription': result['transcription']} if 'transcription' in result else {})}
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except urllib.error.HTTPError as error:
        try: message = json.loads(error.read()).get('error', 'Worker request rejected')
        except (ValueError, AttributeError): message = 'Worker request rejected'
        print(json.dumps({'status': error.code, 'error': message}), file=sys.stderr)
        sys.exit(1)
    except (OSError, ValueError, KeyError) as error:
        print(json.dumps({'error': str(error)}), file=sys.stderr)
        sys.exit(1)
