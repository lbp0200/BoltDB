import socket, time, subprocess

def rd(f):
    line = f.readline()
    if not line: return None
    t = line[:1].decode(); body = line[1:-2].decode()
    if t in '+:': return body
    if t == '-': return 'ERR:'+body
    if t == '$':
        n = int(body)
        if n < 0: return None
        return f.read(n+2)[:-2].decode(errors='replace')
    if t in '*~>':
        n = int(body)
        if n < 0: return None
        return [rd(f) for _ in range(n)]
    if t == '%':
        n = int(body)
        return {rd(f): rd(f) for _ in range(n)}
    if t == '_': return None
    return line

def cmd(f, s, *args):
    buf = ('*%d\r\n' % len(args)).encode()
    for a in args:
        a = str(a).encode() if not isinstance(a, bytes) else a
        buf += ('$%d\r\n' % len(a)).encode() + a + b'\r\n'
    s.sendall(buf)
    return rd(f)

def newconn(resp3=True):
    s = socket.create_connection(('127.0.0.1', 6399)); s.settimeout(0.5)
    f = s.makefile('rb')
    if resp3: cmd(f, s, 'HELLO', '3')
    return s, f

def drain(f, label):
    time.sleep(0.25)
    try:
        print('  ', label, ':', rd(f))
    except Exception:
        print('  ', label, ': TIMEOUT')

s2, f2 = newconn(False)
print('=== tracking_total_keys: 读 key 后计数 ===')
s4, f4 = newconn()
cmd(f4, s4, 'CLIENT', 'TRACKING', 'ON')
cmd(f4, s4, 'GET', 'tk:a'); cmd(f4, s4, 'GET', 'tk:b')
def info_all():
    return {l.split(':')[0]: l.split(':')[1] for l in subprocess.run(['redis-cli','-p','6399','INFO','all'], capture_output=True, text=True).stdout.splitlines() if ':' in l}
d = info_all()
print('after 2 GETs:', {k: d[k] for k in ['tracking_clients','tracking_total_keys','tracking_total_items','tracking_total_prefixes']})
print('TRACKING OFF:', cmd(f4, s4, 'CLIENT', 'TRACKING', 'OFF'))
d = info_all()
print('after OFF:', {k: d[k] for k in ['tracking_clients','tracking_total_keys','tracking_total_items']})
print('=== 上限: tracking-table-max-keys ===')
print(subprocess.run(['redis-cli','-p','6399','CONFIG','GET','tracking-table-max-keys'], capture_output=True, text=True).stdout)
print('=== MGET / 不存在的 key / 只读命令是否追踪 ===')
cmd(f4, s4, 'CLIENT', 'TRACKING', 'ON')
print('MGET tk:a tk:b tk:c:', cmd(f4, s4, 'MGET', 'tk:a', 'tk:b', 'tk:c'))
d = info_all()
print('after MGET 3 keys:', {k: d[k] for k in ['tracking_total_keys','tracking_total_items']})
print('HGETALL h (missing):', cmd(f4, s4, 'HGETALL', 'h'))
print('EXISTS tk:a:', cmd(f4, s4, 'EXISTS', 'tk:a'))
d = info_all()
print('after HGETALL+EXISTS:', {k: d[k] for k in ['tracking_total_keys','tracking_total_items']})
print('SET tk:a 1:', cmd(f2, s2, 'SET', 'tk:a', '1'))
drain(f4, 'push after write to tracked key')
print('=== OPTOUT ===')
s5, f5 = newconn()
cmd(f5, s5, 'CLIENT', 'TRACKING', 'ON', 'OPTOUT')
print('GET tk:a (optout default tracked):', cmd(f5, s5, 'GET', 'tk:a'))
print('SET tk:a 2:', cmd(f2, s2, 'SET', 'tk:a', '2'))
drain(f5, 'push optout default')
print('CACHING NO + GET tk:a:', cmd(f5, s5, 'CLIENT', 'CACHING', 'NO'), cmd(f5, s5, 'GET', 'tk:a'))
print('SET tk:a 3:', cmd(f2, s2, 'SET', 'tk:a', '3'))
drain(f5, 'push optout caching-no')
