🗄️ mini-kv-db

A lightweight, Redis-inspired in-memory key-value store built from scratch featuring Write-Ahead Logging (WAL) for crash recovery, automatic TTL key expiration, and log compaction into clean snapshots.
I built mini-kv-db to explore the core internals of modern storage engines—combining sub-millisecond in-memory reads and writes with durable disk persistence, automated memory reclamation, and atomic snapshot compaction.

✨ Key Features

• In-Memory Key-Value Engine: Fast thread-safe hash map storage supporting core CRUD operations (SET, GET, DEL, EXISTS, KEYS).
• Write-Ahead Logging (WAL): Appends every mutating operation (SET, DEL, EXPIRE) sequentially to disk before acknowledging writes, guaranteeing zero data loss across unexpected crashes or restarts.
• Crash Recovery Replay: Automatically replays the WAL and loads the latest snapshot on startup to reconstruct the exact in-memory state.
• Automatic TTL Key Expiration: Supports per-key Time-To-Live (EXPIRE, TTL) using a hybrid of passive expiration (lazy check on read) and active expiration (background sweep worker) to reclaim memory cleanly.
• Log Compaction & Snapshots: Periodically compacts unbounded append-only WAL files into point-in-time binary/JSON snapshots, dramatically reducing disk footprint and startup recovery time.
• TCP Client-Server Protocol: Accepts concurrent client connections over TCP using a simple, human-readable text/RESP-style command protocol.

🏗️ Storage & Persistence Architecture

Show Code
Download diagram SVG

🛠️ Tech Stack

(Update these to match your exact implementation)
• Language: Go / Rust / C++ / Python
• Concurrency: Read-Write Mutexes (RWMutex) / Event Loop
• Networking: Raw TCP Sockets (net / tokio)
• Storage Format: Append-only binary/CRC32-checksummed WAL & point-in-time snapshots

🚀 Getting Started


1. Clone the Repository

bash
git clone https://github.com/your-username/mini-kv-db.git
cd mini-kv-db
Use code with caution.

2. Build & Start the Server

bash
# Example for Go
go build -o mini-kv-server ./cmd/server
./mini-kv-server --port 6379 --data-dir ./data

# Example for Rust
cargo run --release -- --port 6379 --data-dir ./data
Use code with caution.

3. Connect via CLI or Netcat

bash
# Using the built-in CLI or netcat (nc)
nc localhost 6379
Use code with caution.

⌨️ Supported Commands


Command	Syntax	Description
SET
	SET <key> <value> [EX <seconds>]	Store a key-value pair with an optional TTL in seconds
GET
	GET <key>	Retrieve the value for a key (returns nil if missing/expired)
DEL
	DEL <key>	Delete a key and append the deletion to the WAL
EXISTS
	EXISTS <key>	Check if a non-expired key exists (1 or 0)
EXPIRE
	EXPIRE <key> <seconds>	Set or update the expiration timeout on an existing key
TTL
	TTL <key>	Return remaining time-to-live in seconds (-1 if persistent, -2 if missing)
COMPACT
	COMPACT	Manually trigger WAL compaction into a fresh point-in-time snapshot
PING
	PING	Health check (PONG)

⌨️ Supported CommandsExport to Sheets

Example Session

text
> SET session:101 "active" EX 30
OK
> GET session:101
"active"
> TTL session:101
26
> COMPACT
OK (compacted 1,420 WAL entries into snapshot)
Use code with caution.

⚙️ Configuration Flags


Flag / Env Var	Default	Description
--port
	6379	TCP port the server listens on
--data-dir
	./data	Directory where WAL segments and snapshots are persisted
--compact-threshold
	10MB	WAL size threshold that triggers automatic background compaction
--ttl-sweep-interval
	1s	Frequency of the background expired-key cleanup worker

⚙️ Configuration FlagsExport to Sheets

🧪 Running Tests

bash
# Run unit and crash-recovery tests (WAL replay, TTL expiry, compaction)
go test -v ./...   # or: cargo test / pytest
Use code with caution.

📄 License

Distributed under the MIT License. See LICENSE for more information.
