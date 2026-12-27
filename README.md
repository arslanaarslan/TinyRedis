# Tiny Redis

Tiny Redis is an in-memory key-value server with publish/subscribe messaging. Use `client_test.py` to send commands interactively without formatting RESP requests yourself.

## Start the server

From the project root, run:

```bash
python3 "Tiny Redis/task/main.py"
```

Leave this terminal open. The server listens on port `6379`; its data is lost when it stops. It binds to all network interfaces and has no authentication, so use it only on a trusted network.

## Use the client

Open another terminal in the project root and run:

```bash
python3 client_test.py
```

The client connects to `127.0.0.1:6379`. Enter commands at the `>` prompt, for example:

```text
> PING
PONG
> SET name Alice
OK
> GET name
Alice
> SET greeting "hello world"
OK
> GET greeting
hello world
> DEL name
OK
> GET name
(nil)
```

Use quotes around arguments containing spaces. You can also set an expiration in seconds, for example `SET session active EX 60`. Responses arrive asynchronously, so their display may appear after the next prompt.

## Try publish/subscribe

1. Start two clients in separate terminals, with the server still running.
2. In the first client, enter `SUBSCRIBE news` and wait for `OK`.
3. In the second client, enter `PUBLISH news "hello world"`. It displays `1`, the number of subscribers whose queues accepted the message.
4. The first client displays `['message', 'news', 'hello world']` as soon as the message arrives. You can subscribe to multiple channels with `SUBSCRIBE news sports`.

The count does not guarantee delivery if a subscriber disconnects afterward.

## Manual testing with redis-cli

With the server running, install `redis-cli` if necessary, then open a new terminal and connect:

```bash
redis-cli -h 127.0.0.1 -p 6379
```

Enter commands at the prompt:

```text
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET name Alice
OK
127.0.0.1:6379> GET name
"Alice"
127.0.0.1:6379> DEL name
OK
127.0.0.1:6379> GET name
(nil)
```

Press `Ctrl+C` to exit. Tiny Redis implements only a subset of Redis commands, so `redis-cli` may report unsupported startup commands. Its `SUBSCRIBE` acknowledgment also differs from Redis, so use `client_test.py` for subscription testing. You can still send `PUBLISH news "hello world"` from `redis-cli` while a `client_test.py` client is subscribed.

## Stop

Type `quit` or `exit` in each client, or press `Ctrl+C`, to disconnect. Stop the server with `Ctrl+C` in its terminal.

If the client cannot connect, check that the server is running and that port `6379` is available. The host and port can be changed in `client_test.py`; they must match the server's settings.
