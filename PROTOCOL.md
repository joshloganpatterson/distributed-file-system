# Wire protocol

Two framing rules, because TCP has no concept of a message and every protocol must answer
"where does this one end?":

- **Control messages**: ASCII, terminated by `\n`, space-separated tokens, first token is the
  verb. A trailing `\r` is stripped so telnet works on any platform.
- **Chunk payloads**: preceded by a length, sent as raw bytes. Binary-safe, unlike a delimiter.

Every response begins `OK` or `ERR`. A node address on the wire is `nodeId@host:port`.

This is the same shape HTTP uses: newline-delimited headers, then a `Content-Length`-prefixed body.

## Client → Coordinator

| Command | Response |
|---|---|
| `CREATE <filename> <size>` | `OK <n>`, then `n` lines: `<index> <chunkId> <node@host:port> x3` |
| `COMMIT <chunkId> <nodeId,nodeId,nodeId>` | `OK committed` |
| `COMPLETE <filename>` | `OK complete` |
| `LOOKUP <filename>` | `OK <n>`, then `n` lines: `<index> <chunkId> <node@host:port> ...` |
| `LIST` | `OK <n>`, then `n` lines: `<filename> <size>` |
| `NODES` | `OK <n>`, then `n` lines: `<nodeId> <host:port> ALIVE\|DEAD <age>ms` |

`CREATE` returns a *plan*. Nothing enters the replicas table until `COMMIT` confirms the bytes
landed. A `LOOKUP` line lists only nodes currently believed alive; a line with no nodes means
that chunk is unreachable right now.

## Node → Coordinator

| Command | Response |
|---|---|
| `HEARTBEAT <nodeId> <host> <port>` | `OK` |
| `REPLICATED <chunkId> <nodeId>` | `OK` |

## Client or Node → Storage node

| Command | Response |
|---|---|
| `PUT <chunkId> <length>` then `length` raw bytes | `OK stored <length>` |
| `GET <chunkId>` | `OK <length>` then `length` raw bytes |
| `PING` | `OK PONG` |

## Coordinator → Storage node

| Command | Response |
|---|---|
| `REPLICATE <chunkId> <targetNodeId> <host> <port>` | `OK accepted` |

The source node then acts as an ordinary client of the target and performs a `PUT`, then reports
`REPLICATED` to the coordinator. Re-replication needs almost no new code because a storage node
speaks the protocol on both sides.

## Debugging with telnet

```
$ telnet localhost 9000
LIST
OK 1
test.bin 10485760
NODES
OK 4
node-1 127.0.0.1:9001 ALIVE 412ms
node-2 127.0.0.1:9002 DEAD 8812ms
```

`GET` returns its length on the `OK` line rather than as a 4-byte binary prefix, so the whole
protocol stays telnet-inspectable. The binary prefix returns if the protocol is ever made binary.