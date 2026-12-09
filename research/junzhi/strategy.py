# This source is appended to the self-contained strategy by probe.py prepare.
import datetime
import hmac

_requests = queue.Queue(maxsize=1)
_stopped = threading.Event()
_ticks = queue.Queue(maxsize=16)
_subscription = None
_timer = None
_connection = None
_finished = False


def _plain(value):
    if isinstance(value, float) and not (-float('inf') < value < float('inf')):
        return None
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, bytes):
        return value.decode('gb18030', errors='replace')
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    if hasattr(value, 'columns') and hasattr(value, 'index') and callable(getattr(value, 'to_dict', None)):
        return _plain(value.to_dict(orient='split'))
    if callable(getattr(value, 'tolist', None)):
        return _plain(value.tolist())
    if hasattr(value, 'isoformat'):
        return value.isoformat()
    fields = {name: _plain(getattr(value, name)) for name in dir(value)
              if name.startswith(('m_str', 'm_n', 'm_d', 'm_b'))}
    if not fields:
        raise TypeError('Unsupported QMT result type: ' + type(value).__name__)
    return fields


def _quote_callback(data):
    try:
        _ticks.put_nowait(data)
    except queue.Full:
        pass


def _unsubscribe(context):
    global _subscription
    if _subscription is not None:
        context.unsubscribe_quote(_subscription)
        _subscription = None


def _query(context, request):
    global _subscription
    op = request['op']
    if op == 'ping':
        return {'pid': os.getpid(), 'python': sys.version.split()[0],
                'context': type(context).__name__,
                'trade_detail': callable(globals().get('get_trade_detail_data'))
                or callable(getattr(context, 'get_trade_detail_data', None))}
    if op in ('account', 'asset', 'position', 'order', 'deal'):
        query = globals().get('get_trade_detail_data') or getattr(context, 'get_trade_detail_data', None)
        if not callable(query):
            raise AttributeError('get_trade_detail_data is unavailable in this strategy')
        detail = 'account' if op in ('account', 'asset') else op
        try:
            rows = query(request['account'], request['account_type'], detail)
        except TypeError:
            rows = query(request['account'], request['account_type'], detail, '')
        result = _plain(rows)
        if op == 'account' and isinstance(result, list):
            return [{key: val for key, val in row.items() if 'account' in key.lower()}
                    for row in result]
        return result
    if op == 'quote':
        return _plain(context.get_full_tick([request['symbol']]))
    if op == 'subscribe':
        _unsubscribe(context)
        sub = context.subscribe_quote(request['symbol'], period='tick', callback=_quote_callback)
        if not isinstance(sub, int) or sub < 0:
            raise RuntimeError('subscribe_quote returned %r' % (sub,))
        _subscription = sub
        return sub
    if op == 'poll':
        try:
            return _plain(_ticks.get_nowait())
        except queue.Empty:
            return None
    if op == 'finish':
        _unsubscribe(context)
        return True
    raise ValueError('Unsupported operation')


def pump(context):
    global _timer
    try:
        request, reply = _requests.get_nowait()
    except queue.Empty:
        if _finished and _timer is not None:
            try:
                _unsubscribe(context)
            finally:
                context.cancel_schedule_run(_timer)
                _timer = None
        return
    try:
        reply.put_nowait({'id': request['id'], 'ok': True, 'result': _query(context, request)})
    except Exception as exc:
        reply.put_nowait({'id': request['id'], 'ok': False,
                          'error': '%s: %s' % (type(exc).__name__, exc)})


def _pipe_worker():
    global _connection, _finished
    try:
        _connection = connect_pipe(PIPE_NAME, timeout_ms=15000, stop_event=_stopped)
        _connection.max_frame_size = 128 * 1024
        while not _stopped.is_set():
            frame = _connection.read_frame()
            if frame is None:
                return
            request = loads_pipe_message(frame)
            if request is None or not hmac.compare_digest(str(request.get('token', '')), SESSION_TOKEN):
                return
            reply = queue.Queue(maxsize=1)
            _requests.put((request, reply), timeout=2)
            deadline = time.monotonic() + 8
            while not _stopped.is_set():
                try:
                    response = reply.get(timeout=0.1)
                    _connection.write_frame(dumps_pipe_message(response))
                    break
                except queue.Empty:
                    if time.monotonic() >= deadline:
                        print('Junzhi probe: no response from QMT strategy callback within 8 seconds')
                        return
            if request.get('op') == 'finish':
                return
    except Exception as exc:
        if not _stopped.is_set():
            print('Junzhi probe IPC: %s: %s' % (type(exc).__name__, exc))
    finally:
        _finished = True
        if _connection is not None:
            _connection.close()


def init(ContextInfo):
    global _timer
    start = datetime.datetime.now() + datetime.timedelta(seconds=1)
    try:
        _timer = ContextInfo.schedule_run(pump, start, repeat_times=-1,
                                         interval=datetime.timedelta(seconds=1), name='junzhi_probe')
    except Exception as exc:
        print('Junzhi probe schedule_run: %s: %s; waiting for handlebar' % (type(exc).__name__, exc))
    threading.Thread(target=_pipe_worker, daemon=True).start()


def handlebar(ContextInfo):
    if _timer is None and not _finished:
        pump(ContextInfo)


def stop(ContextInfo):
    _stopped.set()
    if _connection is not None:
        _connection.close()
    try:
        _unsubscribe(ContextInfo)
    finally:
        if _timer is not None:
            ContextInfo.cancel_schedule_run(_timer)
