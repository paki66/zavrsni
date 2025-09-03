# Raft Consensus Algorithm Implementation

A Java implementation of the Raft consensus algorithm using socket-based communication between individual server nodes.

## Overview

This project implements the core Raft consensus algorithm as described in the original paper by Diego Ongaro and John Ousterhout. The implementation uses TCP sockets for inter-node communication and includes leader election, log replication, and basic persistence.

## Architecture

### Main Classes

#### `RaftNode`
The core class that implements the Raft consensus algorithm. Each instance represents a single node in the Raft cluster.

**Key Features:**
- State management (Follower, Candidate, Leader)
- Leader election with randomized timeouts
- Log replication and consistency
- Socket-based RPC communication
- Persistent storage of logs and state

**Key Methods:**
- `start()` - Starts the node server and begins listening for connections
- `addLogEntry(String command)` - Adds a new entry to the log (leader only)
- `getState()` - Returns current node state (FOLLOWER, CANDIDATE, LEADER)

#### `RaftState`
Enumeration defining the three possible states of a Raft node:
- `FOLLOWER` - Default state, receives updates from leader
- `CANDIDATE` - Requesting votes during leader election
- `LEADER` - Coordinates log replication and handles client requests

#### `RaftMessage`
Abstract base class for all inter-node communication messages. Contains nested classes for:
- `RequestVote` - Used during leader election
- `RequestVoteResponse` - Response to vote requests
- `AppendEntries` - Log replication and heartbeats
- `AppendEntriesResponse` - Response to append entries

#### `LogEntry`
Represents a single entry in the replicated log containing:
- `term` - Term when entry was created
- `command` - The actual command/data
- `index` - Position in the log

#### `PersistentState`
Handles persistence of critical Raft state to disk:
- Current term and voted-for information
- Complete log history
- Automatic recovery on node restart

## How to Run

### Prerequisites
- Java 8 or higher
- Gradle 7.2 or higher

### Building the Project
```bash
./gradlew build
```

### Running Multiple Nodes (Demo Mode)
To run a 3-node cluster demonstration:
```bash
./gradlew run
```

This will:
1. Start 3 nodes (node1:8001, node2:8002, node3:8003)
2. Wait for leader election
3. Add sample log entries to demonstrate replication
4. Display final state of all nodes

### Running Individual Nodes
To run nodes manually for custom configurations:

```bash
# Node 1
./gradlew run --args="single node1 8001 node2:8002 node3:8003"

# Node 2 (in separate terminal)
./gradlew run --args="single node2 8002 node1:8001 node3:8003"

# Node 3 (in separate terminal)
./gradlew run --args="single node3 8003 node1:8001 node2:8002"
```

**Arguments:**
- `single` - Run in single node mode
- `<nodeId>` - Unique identifier for this node
- `<port>` - Port number for this node to listen on
- `<peer1:port1> <peer2:port2> ...` - List of peer nodes and their ports

### Configuration

The implementation uses the following default settings:
- **Election timeout:** 150-300ms (randomized)
- **Heartbeat interval:** 50ms
- **Default ports:** 8001, 8002, 8003 for demo mode

## Implementation Details

### Leader Election
- Nodes start as followers with randomized election timeouts
- When timeout expires, node becomes candidate and requests votes
- First node to receive majority votes becomes leader
- Leader sends periodic heartbeats to maintain authority

### Log Replication
- Only leaders accept new log entries
- Leaders replicate entries to all followers
- Entries are committed once replicated to majority
- Followers reject entries that would create inconsistencies

### Persistence
- Critical state (term, vote, log) automatically persisted to disk
- Files created: `raft_state_<nodeId>.dat` and `raft_log_<nodeId>.dat`
- Automatic recovery on node restart

### Network Communication
- TCP sockets for reliable message delivery
- Java object serialization for message format
- Automatic connection management and cleanup
- Thread pool for handling concurrent connections

## Testing

The demo mode provides a basic test of the implementation:
1. Verifies leader election works correctly
2. Tests log replication across all nodes
3. Displays final state for verification

For more extensive testing, run multiple instances manually and observe:
- Leader election after node failures
- Log consistency across nodes
- Recovery after node restarts

## Limitations

This is a basic implementation suitable for learning and demonstration:
- No client API for external applications
- Limited error handling and recovery
- No dynamic membership changes
- Simple in-memory state machine
- No log compaction or snapshotting

## Dependencies

- Java Standard Library
- Gradle build system
- No external libraries required