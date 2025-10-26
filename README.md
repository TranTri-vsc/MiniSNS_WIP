# Mini SNS — gRPC C++ (Login, Follow/Unfollow, List, Timeline with persistence)

A tiny social network built with C++ and gRPC. Users can log in, follow/unfollow others, list users/followers, and enter a real-time timeline. Posts are persisted to simple text files for durability and warm-start of feeds.

---

## Features

- **Login**: create or rejoin a session by username.
- **Follow / Unfollow**: manage who you follow (with basic validation).
- **List**: see all users and your followers.
- **Timeline (bi-directional streaming)**:
  - Live post streaming to and from connected users.
  - **Persistence**: server appends posts to files so timelines survive restarts; users receive recent items on entry.

> The client UI supports these commands: `FOLLOW`, `UNFOLLOW`, `LIST`, `TIMELINE`.

---

## Quick Start

### 1) Build
Make sure you have **gRPC**, **Protocol Buffers**, and a C++17 compiler installed. Then:

```bash
make
```

This builds both the server (`tsd`) and client (`tsc`).

### 2) Run

Start the **server** (default example port 3010; change with `-p`):

```bash
./tsd -p 3010
```

Start a **client** and log in as a user (set host/port/username via flags):

```bash
./tsc -h localhost -p 3010 -u alice
```

---

## Using the Client

When the client starts, you’ll see a prompt. Supported commands:

- `FOLLOW <username>` — follow another user
- `UNFOLLOW <username>` — unfollow a user you currently follow
- `LIST` — display all known users and your followers
- `TIMELINE` — enter real-time timeline mode (post and read messages)

### Examples

```text
Cmd> FOLLOW bob
Command completed successfully

Cmd> LIST
All users: alice, bob, …
Followers: carol, …
```

Enter **timeline** mode:

```text
Cmd> TIMELINE
Now you are in the timeline
```

- Type a line and press **Enter** to post.
- Posts from people who follow you will appear with timestamps.
- Exit with **Ctrl-C** (the client will terminate timeline mode).

---

## Persistence

The server persists posts to simple text files so your feed can be reconstructed after a restart. When you enter `TIMELINE`, recent items are replayed to warm your feed.

> For a clean slate during testing, delete the generated `*.txt` files.

---

## One-Liner Demo

```bash
# Terminal 1
./tsd -p 3010

# Terminal 2
./tsc -h localhost -p 3010 -u alice
# Cmd> FOLLOW bob
# Cmd> TIMELINE
# (type a message to post)

# Terminal 3
./tsc -h localhost -p 3010 -u bob
# Cmd> FOLLOW alice
# Cmd> TIMELINE
# (watch alice’s posts appear live)
```

---

## Project Structure (key files)

- `tsd.cc` — SNS gRPC **server** implementation (user registry, follow graph, timeline stream, persistence).
- `tsc.cc` — SNS gRPC **client** implementation (stub, command handling, timeline streaming).
- `client.h` / `client.cc` — base client loop and UI helpers.
- `sns.proto` — protobuf definitions for RPCs/messages.

---

## Notes

- The program intentionally exits after timeline mode (Ctrl-C) rather than returning to command mode.
- Ports and hostnames are configurable via flags.
