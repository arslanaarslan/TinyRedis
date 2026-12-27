import shlex
import socket
import threading

HOST = "127.0.0.1"
PORT = 6379


def encode_command(parts):
    encoded = [part.encode("utf-8") for part in parts]
    return b"*%d\r\n" % len(encoded) + b"".join(
        b"$%d\r\n" % len(part) + part + b"\r\n" for part in encoded
    )


def read_response(stream):
    line = stream.readline()
    if not line:
        raise EOFError("Server disconnected")
    if not line.endswith(b"\r\n"):
        raise ValueError("Incomplete RESP response")
    prefix, value = line[:1], line[1:-2]
    if prefix in (b"+", b"-"):
        return value.decode("utf-8") if prefix == b"+" else "Error: " + value.decode("utf-8")
    if prefix == b":":
        return int(value)
    if prefix == b"$":
        length = int(value)
        if length == -1:
            return None
        if length < 0:
            raise ValueError("Invalid bulk string length")
        data = stream.read(length + 2)
        if len(data) != length + 2 or not data.endswith(b"\r\n"):
            raise ValueError("Incomplete bulk string")
        return data[:-2].decode("utf-8")
    if prefix == b"*":
        count = int(value)
        if count == -1:
            return None
        if count < 0:
            raise ValueError("Invalid array length")
        return [read_response(stream) for _ in range(count)]
    raise ValueError("Unknown RESP response")


def receive_responses(sock):
    try:
        with sock.makefile("rb") as stream:
            while True:
                response = read_response(stream)
                print("\n" + ("(nil)" if response is None else str(response)), flush=True)
    except (EOFError, OSError, ValueError, UnicodeError) as error:
        print(f"\nConnection closed: {error}", flush=True)


def main():
    try:
        sock = socket.create_connection((HOST, PORT))
    except OSError as error:
        print(f"Error connecting to {HOST}:{PORT}: {error}")
        return

    with sock:
        print(f"Connected to Tiny Redis ({HOST}:{PORT}). Type 'quit' or 'exit' to disconnect.")
        threading.Thread(target=receive_responses, args=(sock,), daemon=True).start()
        try:
            while True:
                try:
                    parts = shlex.split(input("> "))
                except ValueError as error:
                    print(f"Invalid command: {error}")
                    continue
                if not parts:
                    continue
                if len(parts) == 1 and parts[0].upper() in ("EXIT", "QUIT"):
                    break
                sock.sendall(encode_command(parts))
        except (KeyboardInterrupt, EOFError):
            pass
        except OSError as error:
            print(f"Error communicating with server: {error}")
        finally:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            print("\nExiting client.")


if __name__ == "__main__":
    main()
