# Wire Protocol

The DFS components communicate over TCP using a small custom protocol.

TCP provides a byte stream rather than application-level messages, so the protocol needs an explicit way to determine where each message ends. It uses two framing rules:

- **Control messages** are ASCII, terminated by `\n`, and contain space-separated tokens. The first token identifies the command. A trailing `\r` is ignored so commands can also be entered manually through tools such as telnet.
- **Chunk payloads** are sent as raw bytes after their length has been specified. This allows arbitrary binary files to be transferred without relying on delimiters inside the payload.

Every response begins with either:

```text
OK
```

or:

```text
ERR
```

Storage-node addresses are represented as:

```text
nodeId@host:port
```

This keeps the control side of the protocol readable while still allowing chunk contents to be transferred as binary data.

## Client → Coordinator

| Command | Response |
|---|---|
| `CREATE <filename> <size>` | `OK <n>`, followed by `n` lines: `<index> <chunkId> <node@host:port> x3` |
| `COMMIT <chunkId> <nodeId,nodeId,nodeId>` | `OK committed` |
| `COMPLETE <filename>` | `OK complete` |
| `LOOKUP <filename>` | `OK <n>`, followed by `n` lines: `<index> <chunkId> <node@host:port> ...` |
| `LIST` | `OK <n>`, followed by `n` lines: `<filename> <size>` |
| `NODES` | `OK <n>`, followed by `n` lines: `<nodeId> <host:port> ALIVE\|DEAD <age>ms` |

### `CREATE`

`CREATE` asks the coordinator to prepare an upload.

The response contains a placement plan for each chunk, including its chunk ID and the storage nodes selected to hold its replicas.

At this point the coordinator has only decided where the chunks should go. A replica is not recorded as successfully stored until the client later sends `COMMIT`.

This distinction prevents planned replicas from being treated as real replicas when a transfer fails.

### `COMMIT`

After successfully writing a chunk to its assigned storage nodes, the client sends:

```text
COMMIT <chunkId> <nodeId,nodeId,nodeId>
```

The coordinator then records those replicas in its metadata.

### `COMPLETE`

Once all chunks belonging to a file have been uploaded and committed, the client sends:

```text
COMPLETE <filename>
```

This marks the upload as complete.

### `LOOKUP`

`LOOKUP` returns the ordered chunks belonging to a file and the currently available storage nodes for each chunk.

Only nodes that the coordinator currently considers alive are included.

If a chunk is returned without any available nodes, the metadata for the chunk still exists but none of its known replicas are currently reachable.

### `LIST`

`LIST` returns the files known to the coordinator along with their sizes.

### `NODES`

`NODES` returns the coordinator's current view of the storage nodes, including their address, liveness state and the time since the most recent heartbeat.

For example:

```text
node-1 127.0.0.1:9001 ALIVE 412ms
node-2 127.0.0.1:9002 DEAD 8812ms
```

## Storage Node → Coordinator

| Command | Response |
|---|---|
| `HEARTBEAT <nodeId> <host> <port>` | `OK` |
| `REPLICATED <chunkId> <nodeId>` | `OK` |

### `HEARTBEAT`

Storage nodes periodically send:

```text
HEARTBEAT <nodeId> <host> <port>
```

The coordinator uses these messages to update its last-seen time for the node.

If heartbeats stop arriving for longer than the configured timeout, the liveness monitor can mark the node as dead and trigger replica repair.

### `REPLICATED`

When a storage node successfully creates a replacement replica during repair, it reports the result with:

```text
REPLICATED <chunkId> <nodeId>
```

The coordinator can then update its replica metadata and clear the corresponding repair from its in-progress state.

## Client or Storage Node → Storage Node

| Command | Response |
|---|---|
| `PUT <chunkId> <length>` followed by `length` raw bytes | `OK stored <length>` |
| `GET <chunkId>` | `OK <length>` followed by `length` raw bytes |
| `PING` | `OK PONG` |

### `PUT`

`PUT` stores a chunk on a storage node.

The control message specifies both the chunk ID and payload length:

```text
PUT <chunkId> <length>
```

Exactly `length` bytes follow the newline terminating the command.

Because the payload size is known in advance, the receiver does not need to search binary data for a delimiter.

On success, the node responds with:

```text
OK stored <length>
```

### `GET`

`GET` retrieves a stored chunk:

```text
GET <chunkId>
```

If the chunk exists, the node responds with:

```text
OK <length>
```

followed immediately by exactly `length` raw bytes.

The length is included in the readable response header rather than encoded as a separate binary integer. This keeps the control portion of the protocol easy to inspect manually.

### `PING`

`PING` provides a simple connectivity check:

```text
PING
```

with the response:

```text
OK PONG
```

## Coordinator → Storage Node

| Command | Response |
|---|---|
| `REPLICATE <chunkId> <targetNodeId> <host> <port>` | `OK accepted` |

`REPLICATE` is used when the coordinator needs to restore the replication factor of a chunk.

The coordinator chooses:

1. a healthy node that already contains the chunk;
2. a healthy target node that does not contain it.

It then sends the source node:

```text
REPLICATE <chunkId> <targetNodeId> <host> <port>
```

The source retrieves the chunk from its local store and connects directly to the target node.

It transfers the chunk using the same `PUT` command used for ordinary uploads:

```text
source node
    │
    │ PUT <chunkId> <length>
    │ <raw chunk bytes>
    ▼
target node
```

Once the transfer succeeds, the source reports:

```text
REPLICATED <chunkId> <targetNodeId>
```

to the coordinator.

I reused the normal `PUT` path here rather than introducing a second chunk-transfer format specifically for repairs. From the target node's point of view, receiving a repaired replica is the same operation as receiving any other chunk.

## Message Framing

Control messages are newline-delimited:

```text
COMMAND argument argument\n
```

This makes them straightforward to log and inspect.

Chunk data is different because arbitrary binary data may contain any byte value, including newline characters. Chunk transfers therefore use an explicit payload length:

```text
PUT abc123 1024\n
<exactly 1024 bytes>
```

and:

```text
OK 1024\n
<exactly 1024 bytes>
```

The receiver reads exactly the declared number of bytes before considering the payload complete.

This is also why the networking implementation cannot assume that a single socket read will return an entire chunk. TCP may split the data across multiple reads.

## Debugging with telnet

Because control messages are plain text, coordinator operations can be inspected manually.

For example:

```text
$ telnet localhost 9000

LIST
OK 1
test.bin 10485760

NODES
OK 4
node-1 127.0.0.1:9001 ALIVE 412ms
node-2 127.0.0.1:9002 DEAD 8812ms
```

Commands involving raw chunk payloads are less convenient to test manually, but metadata and node-management commands remain readable without any custom tooling.

## Protocol Summary

The protocol deliberately keeps the two kinds of traffic separate:

```text
Control traffic
    │
    └── newline-delimited ASCII

Chunk data
    │
    └── length + raw bytes
```

The coordinator protocol handles placement, metadata, liveness and repair decisions.

The storage-node protocol handles the actual chunk bytes.

Keeping those responsibilities separate matches the rest of the system's architecture: the coordinator decides where data should live, while clients and storage nodes perform the data transfers themselves.
