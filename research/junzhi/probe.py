"""Build the Junzhi strategy and query it over the local CFQuant pipe wire."""
import argparse
import ast
import getpass
import json
import queue
import re
import runpy
import secrets
import subprocess
import sys
import threading
import time
from pathlib import Path


HERE = Path(__file__).resolve().parent
GENERATED = HERE / 'JunzhiReadOnlyProbe.py'
TRANSPORT = HERE.parents[1] / 'cfquant' / 'pipe_transport.py'


def transport_source():
    source = TRANSPORT.read_text(encoding='utf-8').split('class PipeTxClient(object):', 1)[0]
    source = '\n'.join(line for line in source.splitlines() if not line.startswith('from .'))
    # Use the upstream frame and Win32 implementation. Reject remote pipe clients.
    mode = 'PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT,'
    if source.count(mode) != 1:
        raise RuntimeError('Unexpected cfquant pipe_transport.py version')
    return source.replace(mode, mode[:-1] + ' | 0x00000008,')


def prepare(refresh=False):
    if refresh:
        pipe, token = session()
    else:
        token = secrets.token_hex(32)
        pipe = 'junzhi-readonly-' + secrets.token_hex(12)
    source = ('# coding: utf-8\nPIPE_NAME = %r\nSESSION_TOKEN = %r\n' % (pipe, token)
              + transport_source() + '\n' + (HERE / 'strategy.py').read_text(encoding='utf-8'))
    ast.parse(source, feature_version=(3, 6))
    with GENERATED.open('w' if refresh else 'x', encoding='utf-8') as output:
        output.write(source)
    print(GENERATED)


def package(name):
    helpers = runpy.run_path(str(TRANSPORT.with_name('qmt_strategy_package.py')))
    source = GENERATED.read_text(encoding='utf-8')
    payload = helpers['build_package'](name, source, stock='SH600000', period=60)
    destination = HERE / (name + '.rzrk')
    with destination.open('xb') as output:
        output.write(payload)
    print(destination)


def transport():
    namespace = {}
    exec(compile(transport_source(), str(TRANSPORT), 'exec'), namespace)
    return namespace


def session():
    with GENERATED.open(encoding='utf-8') as source:
        nodes = ast.parse(''.join(next(source) for _ in range(3))).body
    return tuple(ast.literal_eval(node.value) for node in nodes)


def summarize(value):
    if isinstance(value, list):
        return {'rows': len(value), 'fields': sorted({field for row in value
                                                     if isinstance(row, dict) for field in row})}
    if isinstance(value, dict):
        return {'keys': sorted(value)}
    return value


def serve(args, wire, outcomes):
    connection = None
    try:
        pipe, token = session()
        connection = wire['create_pipe_instance'](pipe)
        connection.max_frame_size = 8 * 1024 * 1024
        print('Waiting for the Junzhi strategy', flush=True)
        wire['wait_for_pipe_client'](connection)
        sequence = 0

        def call(op, quiet=False):
            nonlocal sequence
            sequence += 1
            connection.write_frame(wire['dumps_pipe_message']({
                'id': sequence, 'op': op, 'token': token, 'account': args.account,
                'account_type': args.account_type, 'symbol': args.symbol,
            }))
            raw = connection.read_frame()
            response = wire['loads_pipe_message'](raw) if raw is not None else None
            if response is None or response.get('id') != sequence:
                raise ConnectionError('Missing or mismatched response for ' + op)
            result = response.get('result')
            if not quiet or result is not None or not response['ok']:
                shown = result if args.show_data or op == 'ping' else summarize(result)
                if not response['ok']:
                    shown = response['error'].replace(args.account, '<account>') if args.account else response['error']
                print(json.dumps({'op': op, 'ok': response['ok'], 'value': shown},
                                 ensure_ascii=True), flush=True)
            return response['ok'], result

        passed, _ = call('ping')
        if args.account:
            for op in ('account', 'asset', 'position', 'order', 'deal'):
                ok, result = call(op)
                passed &= ok and isinstance(result, list)
                if ok and op in ('account', 'asset') and not result:
                    print(op + ': no account row returned', flush=True)
                    passed = False
        ok, result = call('quote')
        passed &= ok and isinstance(result, dict) and bool(result.get(args.symbol))
        if args.subscribe:
            ok, _ = call('subscribe')
            received = False
            if ok:
                deadline = time.monotonic() + args.subscribe
                while time.monotonic() < deadline:
                    ok, tick = call('poll', quiet=True)
                    if not ok or tick is not None:
                        received = ok and tick is not None
                        break
                else:
                    print('No callback received within the observation window', flush=True)
            passed &= received
        ok, _ = call('finish')
        outcomes.put(0 if passed and ok else 1)
    except Exception as exc:
        print('%s: %s' % (type(exc).__name__, exc), file=sys.stderr, flush=True)
        outcomes.put(1)
    finally:
        if connection is not None:
            connection.close()


def smoke(wire, client_python):
    pipe = 'junzhi-transport-check-' + secrets.token_hex(12)
    connection = wire['create_pipe_instance'](pipe)
    source = transport_source() + '\n' + '''
conn = connect_pipe(sys.argv[1])
msg = loads_pipe_message(conn.read_frame())
conn.write_frame(dumps_pipe_message({'challenge': msg['challenge'], 'pid': os.getpid(),
                                    'python': sys.version.split()[0], 'bits': ctypes.sizeof(ctypes.c_void_p) * 8}))
conn.close()
'''
    child = subprocess.Popen([client_python, '-c', source, pipe], creationflags=subprocess.CREATE_NO_WINDOW)
    results = queue.Queue()
    challenge = secrets.token_hex(16)

    def exchange():
        try:
            wire['wait_for_pipe_client'](connection)
            connection.write_frame(wire['dumps_pipe_message']({'challenge': challenge}))
            raw = connection.read_frame()
            results.put(wire['loads_pipe_message'](raw))
        except Exception as exc:
            results.put(exc)

    threading.Thread(target=exchange, daemon=True).start()
    try:
        answer = results.get(timeout=10)
        if not isinstance(answer, dict) or answer.pop('challenge', None) != challenge or answer['pid'] != child.pid:
            raise RuntimeError('Transport challenge failed: %r' % (answer,))
        print(json.dumps(answer))
    except queue.Empty:
        raise RuntimeError('Installed interpreter did not complete exchange, returncode=%s' % child.poll())
    finally:
        connection.close()
        if child.poll() is None:
            child.kill()
        child.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    setup = commands.add_parser('prepare')
    setup.add_argument('--refresh', action='store_true', help='regenerate code and retain the current pipe session details')
    export = commands.add_parser('package', help='export a QMT callback model (requires pycryptodome)')
    export.add_argument('--name', default='CFQ_JUNZHI_RO')
    transport_check = commands.add_parser('smoke')
    transport_check.add_argument('client_python')
    run = commands.add_parser('serve')
    run.add_argument('--account-type', default='stock', choices=['stock', 'credit'])
    run.add_argument('--quote-only', action='store_true')
    run.add_argument('--symbol', default='600000.SH')
    run.add_argument('--timeout', type=float, default=120)
    run.add_argument('--subscribe', type=float, default=0, metavar='SECONDS')
    run.add_argument('--show-data', action='store_true')
    args = parser.parse_args()
    if args.command == 'prepare':
        prepare(args.refresh)
        return 0
    if args.command == 'package':
        package(args.name)
        return 0
    wire = transport()
    if args.command == 'smoke':
        smoke(wire, str(Path(args.client_python).resolve()))
        return 0
    if not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', args.symbol):
        run.error('Use a six-digit securities code with .SH, .SZ or .BJ')
    if args.timeout <= 0 or args.subscribe < 0:
        run.error('Invalid observation timeout')
    args.account = '' if args.quote_only else getpass.getpass('QMT account ID: ').strip()
    if not args.account and not args.quote_only:
        run.error('Account ID is required unless --quote-only is supplied')
    outcomes = queue.Queue()
    threading.Thread(target=serve, args=(args, wire, outcomes), daemon=True).start()
    try:
        return outcomes.get(timeout=args.timeout)
    except queue.Empty:
        print('Timed out waiting for the local strategy session', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
