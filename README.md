# Distributed File System

A distributed file system built from scratch in Java.

The system splits files into chunks, distributes them across multiple storage nodes, and keeps multiple replicas of each chunk. A central coordinator tracks metadata and node health, while clients transfer file data directly to and from the storage nodes.

If a storage node stops responding, the coordinator detects the failure through missed heartbeats and automatically creates replacement replicas on healthy nodes.

I built this project to get a better understanding of distributed systems beyond the usual client/server model. In particular, I wanted to work through the problems around data placement, replication, node failure and recovery, and the separation between a control plane and the actual data path.

## Features

- Files split into **4 MB chunks**
- **3× replication** across storage nodes
- TCP-based communication between components
- Persistent metadata stored in **SQLite**
- Heartbeat-based storage-node monitoring
- Automatic detection of failed nodes
- Automatic repair of under-replicated chunks
- Concurrent request handling
- Direct client-to-storage-node file transfers
- Configurable coordinator and storage nodes
- Separate documented wire protocol
- Command-line client for upload, download and file operations

## Architecture

The system has three main components:

```text
                         ┌─────────────────┐
                         │   Coordinator   │
                         │                 │
                         │ Metadata/SQLite │
                         └────────┬────────┘
                                  │
                    metadata + node management
                                  │
                ┌─────────────────┼─────────────────┐
                │                 │                 │
         ┌──────▼──────┐   ┌──────▼──────┐   ┌──────▼──────┐
         │ Storage Node│   │ Storage Node│   │ Storage Node│
         │      1      │   │      2      │   │      3      │
         └─────────────┘   └─────────────┘   └─────────────┘
                ▲                 ▲                 ▲
                └─────────────────┼─────────────────┘
                                  │
                             file data
                                  │
                               Client
```

The **coordinator** is responsible for metadata, chunk placement, node membership and replication state.

The **storage nodes** hold the actual chunk data on disk.

The **client** asks the coordinator where data should go, then communicates directly with the relevant storage nodes.

One design decision I made early was to keep the coordinator out of the file-data path. Uploading a large file should not mean sending the whole file through the coordinator first. The coordinator decides where chunks belong, but the bytes themselves move between clients and storage nodes.

This keeps its role focused on coordination rather than turning it into a bandwidth bottleneck.

## Uploading a file

When a client uploads a file, it is split into fixed-size chunks.

For each chunk:

1. the client asks the coordinator for storage nodes;
2. the coordinator chooses nodes for the replicas;
3. the client sends the chunk to the selected storage nodes;
4. the storage nodes persist the chunk locally;
5. metadata records where each replica is stored.

Conceptually:

```text
example.bin
│
├── chunk 0 ──► node 1
│           ├─► node 2
│           └─► node 3
│
├── chunk 1 ──► node 2
│           ├─► node 3
│           └─► node 4
│
└── chunk 2 ──► node 1
            ├─► node 3
            └─► node 4
```

The default chunk size is **4 MB** and the target replication factor is **3**.

Chunking means the system does not need to treat a file as one indivisible object. Different chunks can live on different sets of nodes, and individual chunks can be repaired independently after failures.

## Downloading a file

For a download, the client first asks the coordinator for the file's chunk metadata.

The coordinator returns the chunks in order along with the nodes currently believed to hold each one.

The client then retrieves each chunk directly from a storage node and reconstructs the original file locally.

```text
Coordinator
    │
    │ chunk locations
    ▼
  Client
    │
    ├────► Storage Node 2 ───► chunk 0
    │
    ├────► Storage Node 1 ───► chunk 1
    │
    └────► Storage Node 3 ───► chunk 2
```

Again, the coordinator handles metadata but does not proxy the file contents.

## Failure detection

Storage nodes periodically send heartbeats to the coordinator.

The coordinator records when it last heard from each node. A background liveness monitor checks these timestamps and marks nodes as dead when they have stopped sending heartbeats for longer than the configured timeout.

The basic model is:

```text
Storage Node
     │
     │ heartbeat
     ▼
Coordinator
     │
     │ update last-seen time
     ▼
Liveness Monitor
     │
     │ timeout exceeded?
     ▼
mark node dead
```

This is intentionally a simple failure detector. A missed heartbeat does not prove that a machine has permanently failed; it only tells the coordinator that the node has stopped responding within the expected window.

For this project that is enough to trigger replica repair.

## Replica repair

Detecting a dead node is only useful if the system can recover from it.

When a node is declared dead, the coordinator checks which chunks had replicas stored there.

Any chunk that has fallen below the target replication factor becomes a repair candidate.

For example, suppose a chunk has:

```text
chunk 7
├── node 1
├── node 2
└── node 3
```

If node 2 dies:

```text
chunk 7
├── node 1
├── [node 2 - dead]
└── node 3
```

the coordinator finds another healthy node that does not already contain the chunk and asks an existing replica holder to copy it.

After repair:

```text
chunk 7
├── node 1
├── node 3
└── node 4
```

The replication factor is back to three.

The repair process is kept separate from ordinary client uploads. The coordinator tracks repairs that are already in progress so that repeated liveness checks do not continuously schedule duplicate copies of the same chunk.

This was one of the main parts of the project I wanted to implement. Storing three copies during the original upload is straightforward; maintaining three copies after machines disappear is where the replication mechanism becomes more interesting.

## Coordinator

The coordinator acts as the control plane for the system.

Its responsibilities include:

- registering storage nodes;
- tracking heartbeats and node liveness;
- storing file/chunk metadata;
- choosing storage nodes for new chunks;
- returning replica locations to clients;
- detecting under-replicated chunks;
- scheduling replica repair.

The coordinator does **not** store file chunks itself.

Metadata that needs to survive a restart is stored in SQLite. Short-lived runtime state, such as current liveness information and repairs already in progress, is kept in memory.

I kept those two kinds of state separate because they have different purposes. File and replica metadata needs to survive process restarts. A record saying that a repair is currently being attempted does not necessarily need to.

## Storage nodes

A storage node is deliberately simpler than the coordinator.

Each node:

- registers itself with the coordinator;
- sends periodic heartbeats;
- stores chunks on local disk;
- serves chunks to clients;
- accepts new chunks;
- copies chunks to other nodes when asked to perform a repair.

Chunks are stored independently rather than rebuilding a complete file on each node.

A storage node therefore does not need to understand the structure of the original file. It only needs to know how to persist and retrieve chunk IDs.

## Networking

Communication uses TCP sockets with a small custom protocol.

I chose to implement the protocol directly rather than using HTTP or an RPC framework because I wanted the networking layer itself to be part of the project.

Common framing and connection behaviour lives in the shared networking code rather than being reimplemented independently by every component.

For binary data, reads use the expected payload length rather than assuming one socket read corresponds to one complete message. This matters because TCP is a byte stream and does not preserve application-level message boundaries.

Connections also use timeouts and bounded control-message sizes so a broken or malformed peer cannot leave a handler waiting forever or cause it to accept arbitrarily large control messages.

The full message format is documented separately in [`PROTOCOL.md`](PROTOCOL.md).

## Concurrency

Both the coordinator and storage nodes need to handle more than one connection at a time.

The shared server implementation accepts incoming connections and dispatches them to worker threads, allowing one slow request to avoid blocking the entire server.

This matters particularly for storage nodes, where transferring a chunk can take substantially longer than processing a small metadata request.

There is still plenty of room to make the concurrency model more sophisticated, but a threaded server was a good fit for the scale of the project and kept the networking code understandable.

## Metadata

SQLite is used for persistent coordinator metadata.

The database tracks information such as:

```text
files
  │
  └── chunks
        │
        └── replicas
              │
              └── storage nodes
```

This allows the coordinator to answer questions such as:

- Which chunks belong to this file?
- What order should they be reconstructed in?
- Which nodes contain a particular chunk?
- Which chunks lost replicas when a node failed?
- How many healthy replicas currently exist?

Using a real persistent store also means the metadata model is not tied entirely to the lifetime of one Java process.

## Project structure

```text
src/main/java/dfs/
│
├── client/
│   └── DfsClient.java
│
├── common/
│   ├── Config.java
│   ├── Connection.java
│   ├── Log.java
│   ├── Protocol.java
│   ├── ProtocolException.java
│   ├── RequestHandler.java
│   └── ThreadedServer.java
│
├── coordinator/
│   ├── Coordinator.java
│   ├── CoordinatorHandler.java
│   ├── LivenessMonitor.java
│   ├── MetadataStore.java
│   └── ReplicationManager.java
│
└── node/
    ├── ChunkStore.java
    ├── HeartbeatSender.java
    ├── NodeHandler.java
    └── StorageNode.java
```

The packages follow the main components of the system.

`common` contains the protocol, networking and configuration code shared between processes.

`coordinator` contains metadata management, request handling, liveness monitoring and replication repair.

`node` contains local chunk storage, node request handling and heartbeat behaviour.

`client` contains the command-line interface used to interact with the system.

## Running the system

### Requirements

- Java / JDK
- Maven
- SQLite JDBC dependency (handled through Maven)

Build the project with:

```bash
mvn package
```

or use:

```bash
./build.sh
```

Configuration files for the coordinator and storage nodes are included under:

```text
config/
```

For example:

```text
config/
├── coordinator.properties
├── node1.properties
├── node2.properties
├── node3.properties
└── node4.properties
```

Each node runs as a separate process and can be configured independently.

## Failure demo

The easiest way to see the distributed behaviour is to run several storage nodes, upload a file, and then terminate one of the nodes holding a replica.

A typical test looks like:

```text
1. Start coordinator

2. Start storage nodes
   node1
   node2
   node3
   node4

3. Upload a file

4. Verify that its chunks have multiple replicas

5. Kill one storage node

6. Wait for the heartbeat timeout

7. Coordinator marks the node dead

8. Under-replicated chunks are detected

9. Healthy storage nodes create replacement replicas

10. Download the file again
```

The file should remain available despite the node failure, and the system should eventually return its chunks to the target replication factor.

There is also a demo script under:

```text
scripts/demo.sh
```

for exercising the system.

## Protocol

The wire protocol is documented in [`PROTOCOL.md`](PROTOCOL.md).

Messages cover operations including:

- node registration;
- heartbeats;
- upload placement;
- chunk storage;
- chunk retrieval;
- metadata lookup;
- replication requests;
- repair completion.

I kept the protocol documented separately because once multiple independent processes communicate over a network, the message format effectively becomes an interface of its own.

Changing one side without changing the other can break the system even when both components still compile.

## Current limitations

This is a learning project rather than a production distributed file system, and there are several things it deliberately does not solve yet.

### Single coordinator

There is currently one coordinator.

If it goes down, storage nodes may still contain the file data, and persistent metadata remains in SQLite, but clients cannot perform normal coordinated operations until it returns.

Removing that single point of failure would require replicated coordinator state and some mechanism for deciding which coordinator is authoritative.

### No consensus or leader election

The project does not implement Raft, Paxos or another consensus protocol.

Adding multiple coordinators without solving agreement between them would create more problems than it fixes, so I kept the coordinator model explicit rather than pretending the system is highly available.

### No checksum verification

Chunks are replicated, but the current implementation does not maintain checksums for detecting silent corruption.

A useful extension would be storing a checksum alongside each chunk and validating it when chunks are read or replicated.

### No automatic rebalancing

Repair restores missing replicas after failures, but the system does not continuously redistribute chunks just because one healthy node is storing substantially more data than another.

A production system would likely need a separate balancing process.

### Replication is simple

Replica placement and repair are intentionally straightforward.

There is no rack awareness, topology awareness or sophisticated load-based placement strategy. Nodes are treated as independent storage targets.

### No garbage collection

Deleting or replacing metadata would eventually need to be paired with a mechanism for identifying and removing chunks that are no longer referenced.

The current project focuses on storage, retrieval, replication and failure recovery rather than lifecycle management.

## Things I'd add next

The next thing I'd add is a proper automated test suite.

In particular, I'd like tests around:

- metadata operations;
- chunk storage and retrieval;
- protocol framing;
- replica placement;
- failure detection;
- repair scheduling;
- reconstruction of multi-chunk files.

After that, **checksums** would be a useful addition because replication protects against a node disappearing but does not by itself detect corrupted data.

I'd also like to experiment with **parallel chunk transfers**. Uploads and downloads currently favour a simpler execution model. Transferring independent chunks concurrently would improve throughput and introduce some interesting failure-handling questions on the client side.

A more ambitious extension would be **coordinator replication**. That would substantially change the architecture because it introduces the question of agreement between coordinators rather than just copying file chunks between storage nodes.

At that point I'd want to approach it as a separate distributed-systems problem rather than adding a second coordinator and calling it fault tolerant.

## Why I built it

I wanted a distributed-systems project where failure was part of the normal behaviour of the program rather than an exceptional case that just caused everything to stop.

The first version of the idea was fairly simple: split a file into chunks and put those chunks on different servers.

The more interesting questions came after that.

What happens when one of those servers disappears?

Who decides where a replacement copy should go?

How does the system know a server is gone?

Which state needs to survive a restart?

Should the coordinator handle the actual file bytes, or only tell clients where to send them?

How do two Java processes agree on where one network message ends and another begins?

Working through those questions is the main reason I built the project.

The result is still intentionally much smaller than a production system such as HDFS, but it implements the parts I was most interested in understanding: chunked storage, metadata, replication, failure detection, repair, networking and the separation between coordination and data transfer.
