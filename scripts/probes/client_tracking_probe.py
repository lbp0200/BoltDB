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
    s = socket.create_connection(('127.0.0.1', 6399)); s.settimeout(0.6)
    f = s.makefile('rb')
    if resp3: cmd(f, s, 'HELLO', '3')
    return s, f

def drain(f, label):
    time.sleep(0.3)
    try:
        print('  ', label, ':', rd(f))
    except Exception:
        print('  ', label, ': TIMEOUT')

s2, f2 = newconn(False)
print('=== G: FLUSHDB / EXPIRE / EXEC / RENAME / GETREDIR ===')
s4, f4 = newconn()
print('TRACKING ON BCAST PREFIX user::', cmd(f4, s4, 'CLIENT', 'TRACKING', 'ON', 'BCAST', 'PREFIX', 'user:'))
print('SET user:9:', cmd(f2, s2, 'SET', 'user:9', 'x'))
drain(f4, 'push SET user:9')
print('FLUSHDB:', cmd(f2, s2, 'FLUSHDB'))
drain(f4, 'push FLUSHDB')
print('SET user:10:', cmd(f2, s2, 'SET', 'user:10', 'x'))
drain(f4, 'push SET user:10')
print('EXPIRE user:10 1:', cmd(f2, s2, 'EXPIRE', 'user:10', '1'))
drain(f4, 'push EXPIRE')
time.sleep(1.6)
print('GET user:10 after expiry:', cmd(f2, s2, 'GET', 'user:10'))
drain(f4, 'push on lazy expiry')
print('EXEC 2 sets:', cmd(f2, s2, 'MULTI'), cmd(f2, s2, 'SET', 'user:11', 'a'), cmd(f2, s2, 'SET', 'user:12', 'b'), cmd(f2, s2, 'EXEC'))
drain(f4, 'push EXEC #1')
drain(f4, 'push EXEC #2')
print('RENAME user:11 user:13:', cmd(f2, s2, 'RENAME', 'user:11', 'user:13'))
drain(f4, 'push RENAME')
print('GETREDIR:', cmd(f4, s4, 'CLIENT', 'GETREDIR'))
print('tracking_clients:')
print(subprocess.run(['redis-cli','-p','6399','INFO','clients'], capture_output=True, text=True).stdout)
