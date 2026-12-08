"""An MQTT v5 subscriber which reads every message but never acknowledges qos 1 or 2.

It connects with Receive Maximum 65535 (the broker caps it at MaximumInflight), subscribes
to a filter at qos 1, and counts PUBLISH packets until it gets SIGINT or SIGTERM. Then it
disconnects and prints a JSON line with its counts. Once its inflight store is full, every
further qos 1 or 2 delivery to it should be dropped and counted in InflightQuotaDropped.

    python3 slow_subscriber.py HOST PORT FILTER
"""
import json, select, signal, socket, sys, time


def varint(n):
    out = bytearray()
    while True:
        b = n & 127
        n >>= 7
        out.append(b | (128 if n else 0))
        if not n:
            return bytes(out)


def string(v):
    b = v.encode()
    return len(b).to_bytes(2, 'big') + b


def exact(s, n):
    out = b''
    while len(out) < n:
        x = s.recv(n - len(out))
        if not x:
            raise EOFError()
        out += x
    return out


def packet(s):
    h = exact(s, 1)[0]
    n = shift = 0
    while True:
        b = exact(s, 1)[0]
        n += (b & 127) << shift
        shift += 7
        if not b & 128:
            break
    return h, exact(s, n)


def send(s, header, body):
    s.sendall(bytes([header]) + varint(len(body)) + body)


def main():
    host, port, filt = sys.argv[1], int(sys.argv[2]), sys.argv[3]
    s = socket.create_connection((host, port), timeout=5)
    props = b'\x21' + (65535).to_bytes(2, 'big')  # Receive Maximum
    body = string('MQTT') + b'\x05\x02' + (60).to_bytes(2, 'big') + varint(len(props)) + props
    body += string(f'slow-subscriber-{time.time_ns()}')
    send(s, 0x10, body)
    h, b = packet(s)
    if h >> 4 != 2 or b[1] != 0:
        sys.exit(f'connect refused: {b.hex()}')
    send(s, 0x82, b'\x00\x01' + b'\x00' + string(filt) + b'\x01')
    h, b = packet(s)
    if h >> 4 != 9 or b[-1] > 2:
        sys.exit(f'subscribe refused: {b.hex()}')
    print(json.dumps({'subscribed': filt}), flush=True)

    stop = []
    signal.signal(signal.SIGINT, lambda *_: stop.append(1))
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    counts = {'qos0': 0, 'qos1': 0, 'qos2': 0}
    ping = time.monotonic()
    try:
        while not stop:
            if time.monotonic() - ping > 20:
                send(s, 0xC0, b'')
                ping = time.monotonic()
            if not select.select([s], [], [], 0.5)[0]:
                continue
            h, b = packet(s)
            if h >> 4 == 3:
                counts[f'qos{(h >> 1) & 3}'] += 1  # never acknowledged
    except (OSError, EOFError) as e:
        counts['error'] = repr(e)
    try:
        send(s, 0xE0, b'\x00\x00')  # normal disconnect, no properties
        s.close()
    except OSError:
        pass
    print(json.dumps(counts), flush=True)


if __name__ == '__main__':
    main()
