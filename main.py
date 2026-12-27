import queue
import socket
import threading
import time


HOST = "0.0.0.0"
PORT = 6379
BUFFER_SIZE = 1024
OUTGOING_QUEUE_SIZE = 128
STORE_LOCK = threading.Lock()


class ClientConnection:
    def __init__(self, sock, pubsub=None, queue_size=OUTGOING_QUEUE_SIZE):
        self.socket = sock
        self.pubsub = pubsub
        self.outgoing = queue.Queue(maxsize=queue_size)
        self.lock = threading.Lock()
        self.closed = False
        self.writer = threading.Thread(target=self._write, daemon=True)
        self.writer.start()

    def sendall(self, data):
        with self.lock:
            if self.closed:
                raise OSError("Connection closed")
            try:
                self.outgoing.put_nowait(data)
            except queue.Full:
                self._close_locked()
                raise OSError("Outgoing queue full")

    def _close_locked(self):
        if self.closed:
            return
        self.closed = True
        try:
            self.socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.socket.close()
        # Wake an idle writer; a full queue already has work to wake it.
        try:
            self.outgoing.put_nowait(None)
        except queue.Full:
            pass

    def close(self):
        with self.lock:
            self._close_locked()

    def finish(self):
        with self.lock:
            if not self.closed:
                try:
                    self.outgoing.put_nowait(None)
                except queue.Full:
                    self._close_locked()

    def _write(self):
        try:
            while True:
                data = self.outgoing.get()
                with self.lock:
                    if self.closed or data is None:
                        break
                self.socket.sendall(data)
        except OSError:
            pass
        finally:
            self.close()
            if self.pubsub is not None:
                self.pubsub.remove(self)


class PubSub:
    def __init__(self):
        self.channels = {}
        self.lock = threading.Lock()

    def subscribe(self, client, channels):
        with self.lock:
            client.sendall(b"+OK\r\n")
            for channel in channels:
                self.channels.setdefault(channel, set()).add(client)

    def remove(self, client):
        with self.lock:
            self._remove(client)

    def _remove(self, client):
        for channel, subscribers in list(self.channels.items()):
            subscribers.discard(client)
            if not subscribers:
                del self.channels[channel]

    def publish(self, channel, message):
        parts = [part.encode("utf-8") for part in ("message", channel, message)]
        data = b"*3\r\n" + b"".join(
            b"$%d\r\n" % len(part) + part + b"\r\n" for part in parts
        )
        with self.lock:
            delivered = 0
            for client in tuple(self.channels.get(channel, ())):
                try:
                    client.sendall(data)
                    delivered += 1
                except OSError:
                    self._remove(client)
            return delivered


def parse_resp(data: bytes):
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("Invalid UTF-8")

    text = data
    if not text.startswith(b"*"):
        raise ValueError("Request must start with *")

    first_crlf = text.find(b"\r\n")
    if first_crlf == -1:
        raise ValueError("Missing CRLF after array count")

    try:
        count = int(text[1:first_crlf])
    except ValueError:
        raise ValueError("Invalid array length")

    if count < 0:
        raise ValueError("Negative array length")

    pos = first_crlf + 2
    elements = []

    for _ in range(count):
        if pos >= len(text) or text[pos:pos + 1] != b"$":
            raise ValueError("Expected bulk string prefix $")

        crlf_pos = text.find(b"\r\n", pos)
        if crlf_pos == -1:
            raise ValueError("Missing CRLF after bulk string length")

        try:
            str_len = int(text[pos + 1 : crlf_pos])
        except ValueError:
            raise ValueError("Invalid bulk string length")

        if str_len < 0:
            raise ValueError("Negative bulk string length")

        val_start = crlf_pos + 2
        val_end = val_start + str_len
        if val_end + 2 > len(text):
            raise ValueError("Unexpected end of bulk string data")

        if text[val_end : val_end + 2] != b"\r\n":
            raise ValueError("Bulk string data not followed by CRLF")

        try:
            elements.append(text[val_start:val_end].decode("utf-8"))
        except UnicodeDecodeError:
            raise ValueError("Invalid UTF-8")
        pos = val_end + 2

    if pos != len(text) and text[pos:].strip() != b"":
        raise ValueError("Trailing data after RESP message")

    return elements


def handle_client(client_socket, store, data=None, pubsub=None):
    if data is None:
        data = client_socket.recv(BUFFER_SIZE)

    if not data:
        return False

    try:
        elements = parse_resp(data)
        if not elements:
            raise ValueError("Empty command")
    except ValueError:
        client_socket.sendall(b"-Parsing error!\r\n")
        return False

    command = elements[0].upper()
    args = elements[1:]

    if command == "SUBSCRIBE":
        if not args:
            client_socket.sendall(b"-Parsing error!\r\n")
        else:
            pubsub.subscribe(client_socket, args)
        return False

    if command == "PUBLISH":
        if len(args) != 2:
            client_socket.sendall(b"-Parsing error!\r\n")
        else:
            count = pubsub.publish(args[0], args[1])
            client_socket.sendall(b":%d\r\n" % count)
        return False

    if command == "PING":
        if len(args) == 0:
            client_socket.sendall(b"+PONG\r\n")
            return False
        if len(args) == 1:
            msg = args[0]
            client_socket.sendall(f"${len(msg.encode('utf-8'))}\r\n{msg}\r\n".encode("utf-8"))
            return False
        client_socket.sendall(b"-Parsing error!\r\n")
        return False

    if command == "ECHO":
        if len(args) == 1:
            msg = args[0]
            client_socket.sendall(f"${len(msg.encode('utf-8'))}\r\n{msg}\r\n".encode("utf-8"))
            return False
        client_socket.sendall(b"-Parsing error!\r\n")
        return False

    if command == "SET":
        if len(args) not in (2, 4) or (len(args) == 4 and args[2].upper() != "EX"):
            client_socket.sendall(b"-Parsing error!\r\n")
            return False
        expiration = None
        if len(args) == 4:
            try:
                seconds = int(args[3])
                if seconds < 0:
                    raise ValueError
                expiration = time.monotonic() + seconds
            except (ValueError, OverflowError):
                client_socket.sendall(b"-Parsing error!\r\n")
                return False
        with STORE_LOCK:
            store[args[0]] = (args[1], expiration)
        client_socket.sendall(b"+OK\r\n")
        return False

    if command == "GET":
        if len(args) != 1:
            client_socket.sendall(b"-Parsing error!\r\n")
        else:
            with STORE_LOCK:
                entry = store.get(args[0])
                if entry is not None and entry[1] is not None and time.monotonic() >= entry[1]:
                    del store[args[0]]
                    entry = None
            if entry is None:
                client_socket.sendall(b"$-1\r\n")
            else:
                value = entry[0].encode("utf-8")
                client_socket.sendall(b"$%d\r\n" % len(value) + value + b"\r\n")
        return False

    if command == "DEL":
        if len(args) != 1:
            client_socket.sendall(b"-Parsing error!\r\n")
        else:
            with STORE_LOCK:
                store.pop(args[0], None)
            client_socket.sendall(b"+OK\r\n")
        return False

    if command == "EXIT":
        if len(args) == 0:
            return True
        client_socket.sendall(b"-Parsing error!\r\n")
        return False

    client_socket.sendall(b"-Unknown command!\r\n")
    return False


def message_end(data):
    if not data.startswith(b"*"):
        raise ValueError("Request must start with *")
    end = data.find(b"\r\n")
    if end == -1:
        return None
    count = int(data[1:end])
    if count < 0:
        raise ValueError("Negative array length")
    pos = end + 2
    for _ in range(count):
        if pos >= len(data):
            return None
        if data[pos:pos + 1] != b"$":
            raise ValueError("Expected bulk string")
        end = data.find(b"\r\n", pos)
        if end == -1:
            return None
        length = int(data[pos + 1:end])
        if length < 0:
            raise ValueError("Negative bulk string length")
        pos = end + 2 + length
        if len(data) < pos + 2:
            return None
        if data[pos:pos + 2] != b"\r\n":
            raise ValueError("Missing bulk string terminator")
        pos += 2
    return pos


def serve_client(client_socket, store, server, pubsub):
    try:
        client = ClientConnection(client_socket, pubsub)
        buffer = b""
        flush = False
        try:
            while True:
                data = client_socket.recv(BUFFER_SIZE)
                if not data:
                    return
                buffer += data
                while buffer:
                    try:
                        end = message_end(buffer)
                    except ValueError:
                        client.sendall(b"-Parsing error!\r\n")
                        flush = True
                        return
                    if end is None:
                        break
                    if handle_client(client, store, buffer[:end], pubsub):
                        server.shutdown(socket.SHUT_RDWR)
                        return
                    buffer = buffer[end:]
        except OSError:
            return
        finally:
            pubsub.remove(client)
            if flush:
                client.finish()
            else:
                client.close()
    except Exception:
        client_socket.close()
        raise


def run_server():
    store = {}
    pubsub = PubSub()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((HOST, PORT))
        server.listen()

        while True:
            try:
                client_socket, _ = server.accept()
            except OSError:
                break
            threading.Thread(target=serve_client, args=(client_socket, store, server, pubsub), daemon=True).start()


if __name__ == "__main__":
    run_server()