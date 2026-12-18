# Job runner — SOC 3010 Operating Systems term project

**Team number:** 8 &nbsp;·&nbsp; **Team leader:** Musakulov Temur (U2410147)

**Members:** Musakulov Temur (U2410147), Boboyorv Islomjon (U2410055), Muxiddinov Shohjahon (U2410151), Odilov Avazbek (U2410175). A team of four declares all five components; one member owns two.

A small job runner in C for Ubuntu. A **client** submits a shell command, the **server** keeps the queue and picks the next job with its scheduling policy, and a **worker** on another machine runs the job under `fork`/`exec`, captures its output, enforces its time limit and reports the honest exit status. Part 2: the server keeps a journal (`jobs.log`), so no accepted job is lost when it is killed and started again.

## Who owns what

| Component | Owner | Main files |
|---|---|---|
| Protocol and client | Boboyorv Islomjon (U2410055) | `src/client.c`, `src/common.h`, protocol in `src/server.c` (`handle_request`) |
| Scheduler and policy | Muxiddinov Shohjahon (U2410151) | `src/server.c`: `policy_next`, `dispatch`; `tests/policy_trace.sh` |
| Worker and limits | Odilov Avazbek (U2410175) | `src/worker.c` |
| Durability and recovery | Musakulov Temur (U2410147) | `src/server.c`: `apply`, `record`, `set_state`, `recover`, `save_output`, `serve_worker`; `src/journal.h` (given) |
| Operations and report (and testing and load) | Musakulov Temur (U2410147) | `Makefile`, `tests/rows.sh`, `report.pdf`, this README |

## Build

```sh
make            # builds ./server ./worker ./client in the root
make clean
```

Needs only `build-essential` (Ubuntu 22.04 or 24.04). `src/journal.h` is the given file, unchanged.

## Run

```sh
./server 5000                          # on the server machine
./worker 192.168.1.23 5000 2           # on the worker machine: server's address (from `ip a`), port, K
./client 192.168.1.23 5000 submit "echo hello" 10 [priority]
./client 192.168.1.23 5000 status T8-1
./client 192.168.1.23 5000 cancel T8-1
./client 192.168.1.23 5000 fetch  T8-1
```

| Verb | Prints | Exit code |
|---|---|---|
| `submit "<command>" <timeout> [priority]` | the new id, e.g. `T8-7` | 0 |
| `status <id>` | `T8-7 QUEUED` / `RUNNING` / `DONE 0` / `KILLED TIMEOUT` / `KILLED SIGNAL 9` / `CANCELLED` | 0 |
| `cancel <id>` | `T8-7 CANCELLED`, or `T8-7 ALREADY FINISHED` | 0 · 1 |
| `fetch <id>` | the output, byte for byte; not finished: `T8-7 NOT FINISHED` on stderr | 0 · 1 |
| any verb, unknown id | `T8-99 UNKNOWN` | 2 |
| server unreachable | `client: cannot connect to <host>:<port>` on stderr | 3 |

The scheduling policy is **priority with aging** (default). `SCHED_POLICY=fifo ./server 5000` switches to FIFO.

## Protocol

TCP, one message per line ending in `\n`, read in a loop (`struct reader` in `src/common.h`). The worker connects to the server.

| Message | From → to | Answer |
|---|---|---|
| `SUBMIT <timeout> <priority> <command>` | client → server | `OK <id>` or `ERR <reason>` |
| `STATUS <id>` | client → server | `<id> <state>` |
| `CANCEL <id>` | client → server | `<id> CANCELLED` or `<id> ALREADY FINISHED` |
| `FETCH <id>` | client → server | `OUTPUT <n>` then exactly n bytes, or `<id> NOT FINISHED` |
| (unknown id) | | `<id> UNKNOWN` |
| `HELLO <K>` | worker → server, first line | none |
| `RUN <id> <timeout> <command>` | server → worker | later a `REPORT` |
| `CANCEL <id>` | server → worker | later a `REPORT ... CANCELLED` |
| `REPORT <id> <n> <final state>` then n bytes of output | worker → server | none |

The answer to `fetch` and a `REPORT` carry many lines that may not end in `\n`, so they use a length prefix. Output is kept up to the first **64 KiB** per job (stdout and stderr in one pipe); the rest is read and dropped.

## Design rules

- All job records live in one table in the server (`jobs[]`, one mutex). Every change goes through `record()`: journal line first (`journal_append`, fsync), then `apply()`, then the answer. `set_state()` is the only place a state changes.
- `apply()` never writes the journal; at start the server replays `jobs.log` with `apply()` alone, then puts every `RUNNING` job back to `QUEUED`.
- A job's output is written to `out/<id>` (fsync, rename) before the job is journalled as finished.
- The worker starts jobs only in `run_job()`: `fork`, `setpgid(0,0)`, stdout+stderr into a pipe, `execl("/bin/sh", "sh", "-c", cmd)`. Timeout, cancel and SIGTERM kill the whole group with `kill(-pgid, SIGKILL)` and remember why.
- Children are reaped with the `waitpid(-1, …, WNOHANG)` loop after SIGCHLD; descriptors are close-on-exec and closed when done.
- SIGTERM: the server prints a line, closes its listening socket and exits; the worker kills its jobs, reaps them, reports them as `KILLED SIGNAL 9` and exits.

Journal lines (`jobs.log`):

```text
SUBMIT T8-7 10 0 sort big.txt          id, timeout, priority, command
STATE T8-7 RUNNING 1                   worker id
STATE T8-7 DONE 0 | KILLED TIMEOUT | KILLED SIGNAL 9 | CANCELLED | QUEUED
```

## Tests

```sh
bash tests/rows.sh           # rows 1–13 of Details 1 §5.4 and Details 2 §4, unattended (port 5000)
bash tests/policy_trace.sh   # the trace that shows priority and aging
```

`rows.sh` deletes `jobs.log` and `out/` first; logs go to `tests/logs/`. `jobs.log`, `out/` and the binaries are in `.gitignore`.
