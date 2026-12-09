"""Package and exercise the upstream single-model bridge on this Windows host."""
import argparse
import getpass
import json
import os
import queue
import secrets
import socket
import sys
import xml.etree.ElementTree as ET
from pathlib import Path


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DEPLOYMENT = HERE / '.lite-local'
CONFIG = DEPLOYMENT / 'launch.json'
MODEL = 'CFQ_JUNZHI_LITE'
BRIDGE = 'junzhi_lite'
SYMBOL = '600000.SH'
sys.path.insert(0, str(ROOT))


def prepare(root, binding):
    from cfquant.channels import channels_for_bridge
    from cfquant.qmt_strategy_deploy import managed_source
    from cfquant.qmt_strategy_package import build_package

    config = root / 'config' / 'indexUserConfig.xml'
    records = [item for item in ET.parse(config).getroot().findall('.//strategyTrade/item')
               if item.get('name') == binding and item.get('accountType') == '2' and item.get('account')]
    accounts = {item.get('account') for item in records}
    if len(accounts) > 1:
        raise ValueError('Multiple stock-account bindings match ' + binding)
    account = next(iter(accounts), None) or getpass.getpass('Junzhi stock account ID: ').strip()
    if not account.isdecimal():
        raise ValueError('Expected a numeric stock account ID')
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
    nonce = secrets.token_hex(12)
    identity = {'account_id': account, 'account_type': 'STOCK', 'bridge_id': BRIDGE,
                'channels': channels_for_bridge(BRIDGE), 'pipe_name': 'cfquant_junzhi_' + nonce}
    descriptor = {'mode': 'lite', 'role': 'combined', 'generation': nonce, 'runtime_key': nonce}
    source = managed_source(ROOT / 'qmt_scripts' / 'CFQUANT_LITE.py', CONFIG, identity, descriptor)
    compile(source, MODEL + '.py', 'exec')
    package = build_package(MODEL, source, stock='SH600000', period=60)
    DEPLOYMENT.mkdir(exist_ok=True)
    destination = HERE / (MODEL + '.rzrk')
    if CONFIG.exists() or destination.exists():
        raise FileExistsError('The deployment already exists. Reuse its model and configuration.')
    destination.write_bytes(package)
    CONFIG.write_text(json.dumps({'identity': identity, 'port': port, 'token': secrets.token_hex(32)}),
                      encoding='utf-8')
    print(destination, flush=True)


def settings():
    config = json.loads(CONFIG.read_text(encoding='utf-8'))
    identity = config['identity']
    routes_file = DEPLOYMENT / 'config' / 'cfquant_web_config.json'
    routes_file.parent.mkdir(parents=True, exist_ok=True)
    if not routes_file.exists():
        routes_file.write_text(json.dumps({
            'default_account_key': BRIDGE, 'data_provider_account_key': BRIDGE,
            'account_configs': {BRIDGE: {'account_id': identity['account_id'],
                                        'account_type': identity['account_type'],
                                        'bridge_id': BRIDGE, 'mode': 'lite', 'data_provider': True}},
        }), encoding='utf-8')
    env = {'CFQUANT_HOME': str(DEPLOYMENT), 'CFQUANT_RUNTIME_DIR': str(DEPLOYMENT),
           'CFQUANT_SOCKET_BIND_HOST': '127.0.0.1', 'CFQUANT_SOCKET_PORT': str(config['port']),
           'CFQUANT_SOCKET_TOKEN': config['token']}
    os.environ.update(env)
    return config


def serve(config):
    from cfquant import configure, pipe_transport
    from cfquant.pipe_hub import CfquantPipeHub

    configure(host='127.0.0.1', port=config['port'], token=config['token'])
    # Win32 PIPE_REJECT_REMOTE_CLIENTS. The upstream accept path uses PIPE_WAIT here.
    pipe_transport.PIPE_WAIT |= 0x00000008
    identity = config['identity']
    hub = CfquantPipeHub(pipe_name=identity['pipe_name'], show=False,
                        default_request_channel=identity['channels']['normal'])
    print('Starting loopback SDK listener on port %d' % config['port'], flush=True)
    try:
        hub.start()
    finally:
        hub.close()


def check(config, subscribe):
    from cfquant import configure, xtdata
    from cfquant.qmt_strategy_deploy import PipeStrategyController
    from cfquant.xttrader import XtQuantTrader
    from cfquant.xttype import StockAccount

    identity = config['identity']
    configure(host='127.0.0.1', port=config['port'], token=config['token'],
              bridge_id=BRIDGE, transport='center', timeout=12)
    generation = identity['pipe_name'].rsplit('_', 1)[1]
    controller = PipeStrategyController()
    try:
        readiness = controller(identity, {'enabled': True, 'mode': 'lite',
                                          'generation': generation, 'runtime_key': generation})
        if readiness.get('state') != 'running':
            raise RuntimeError('The managed strategy has not reported running')
    finally:
        controller.close()
    account = StockAccount(identity['account_id'], identity['account_type'])
    trader = XtQuantTrader('', account=account)
    try:
        trader.start()
        asset = trader.query_stock_asset(account)
        orders = trader.query_stock_orders(account)
        if asset is None or orders is None:
            raise RuntimeError('The model did not return account and order data')
        if str(getattr(asset, 'account_id', '')) != identity['account_id']:
            raise RuntimeError('Asset response does not match the configured account')
        positions = trader.query_stock_positions(account)
        trades = trader.query_stock_trades(account)
        tick = xtdata.get_full_tick([SYMBOL])
        print(json.dumps({'asset': True, 'positions': None if positions is None else len(positions),
                          'orders': len(orders), 'trades': None if trades is None else len(trades),
                          'quote': bool(tick.get(SYMBOL))}), flush=True)
        if not tick.get(SYMBOL) or positions is None or trades is None:
            return 1
        if subscribe:
            events = queue.Queue(maxsize=1)

            def on_quote(data):
                try:
                    events.put_nowait(data)
                except queue.Full:
                    pass

            seq = xtdata.subscribe_quote(SYMBOL, period='tick', callback=on_quote)
            if not isinstance(seq, int) or seq < 0:
                raise RuntimeError('Quote subscription returned %r' % seq)
            try:
                data = events.get(timeout=subscribe)
                print(json.dumps({'quote_callback': bool(data), 'subscription': seq}), flush=True)
                return 0 if data else 1
            except queue.Empty:
                print('No tick callback in the observation window', flush=True)
                return 2
            finally:
                xtdata.unsubscribe_quote(seq)
        return 0
    finally:
        trader.stop()


def status(config):
    identity = config['identity']
    state = json.loads((DEPLOYMENT / 'status' / 'cfquant_pipe_hub_status.json').read_text(encoding='utf-8'))
    names = [identity['channels'][key] for key in ('normal', 'trade')]
    channels = state['qmt_channel_states']
    report = {'hub_pid': state['pid'], 'channels': {}}
    for name in names:
        channel = channels.get(name, {})
        tx = channel.get('tx') or {}
        report['channels'][name] = {'ready': channel.get('ready', False), 'model_pid': tx.get('process_id'),
                                   'model_instance': tx.get('instance_id')}
    print(json.dumps(report), flush=True)
    return 0 if all(entry['ready'] for entry in report['channels'].values()) else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    build = commands.add_parser('prepare')
    build.add_argument('qmt_root', type=Path)
    build.add_argument('--binding', default='CFQ_JUNZHI_TICK')
    commands.add_parser('serve')
    test = commands.add_parser('check')
    test.add_argument('--subscribe', type=int, default=0)
    commands.add_parser('status')
    args = parser.parse_args()
    if args.command == 'prepare':
        prepare(args.qmt_root, args.binding)
        return 0
    config = settings()
    if args.command == 'serve':
        serve(config)
    elif args.command == 'check':
        return check(config, args.subscribe)
    else:
        return status(config)
    return 0


if __name__ == '__main__':
    sys.exit(main())
