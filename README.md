# CKB CID backend server

This daemon is the **sequencer** for [Common Intention Dispatch (CID)](https://github.com/CKBCID/ckb-common-intention-dispatch)
on CKB. Users lock assets in Intention cells and choose a settlement
contract called a **Process**. For each registered Process, the daemon
finds its Intentions, runs its code locally in CKB-VM, and submits the
resulting transactions without holding a signing key.

**How the backend modules work together** · 2 min 31 sec

Unmute for English narration. English and Chinese subtitles are visible throughout.

https://github.com/user-attachments/assets/85edb17a-6357-4416-9649-a08259fb6172

[Follow the code](docs/flow/README.md#follow-the-code)

## Architecture

`cid-backend-daemon` starts the service and connects to CKB through
[CkbRpc](crates/cid-backend-daemon/src/ckb_rpc.rs). `cid-backend-core`
schedules work and runs the Process code. Follow arrows **1–9** for one
Process that produces a transaction. The dashed arrow returns the batch
report to the loop. Other Process workers can run in parallel.

![main.rs calls DigestLoop, which checks CKB, resolves cells, plans a batch through SSRI and scans the indexer. A ProcessWorker calls SSRI to build a transaction, validates it and submits it through CkbRpc. Later ticks check the node for confirmation.](docs/ckb-architecture.svg)

| Arrows | Module calls |
| --- | --- |
| 1 | [main.rs](crates/cid-backend-daemon/src/main.rs) loads the [Process registry](crates/cid-backend-core/src/registry.rs) from JSON and creates one worker per Process. Each poll calls `DigestLoop::tick`. |
| 2–5 | [DigestLoop](crates/cid-backend-core/src/digest_loop.rs) checks the tip and pending transactions with the node. It resolves [code](crates/cid-backend-core/src/code_deps.rs) and [state](crates/cid-backend-core/src/process.rs), gets a batch plan and [scans the indexer](crates/cid-backend-core/src/scan.rs). |
| 6 | The loop calls [ProcessWorker::start_batch](crates/cid-backend-core/src/workers.rs) to send the plan, context and candidate cells in a `RunBatch` job. |
| 7–9 | [run_process_batch](crates/cid-backend-core/src/process_batch.rs) runs the Process and [checks the proposed transaction](crates/cid-backend-core/src/assemble.rs). The [submission module](crates/cid-backend-core/src/submit.rs) sends it to the node only after preflight succeeds. |

Steps **4** and **7** share one implementation of Script-Sourced Rich
Information (SSRI). [EmbeddedSsri](crates/cid-backend-core/src/ssri.rs)
runs the Process binary in CKB-VM for both callers. Planning uses an empty
host. The worker gives both `handle` and `assemble` access to
[live chain data](crates/cid-backend-core/src/host_query.rs) through
`CkbRpc`. For example, `handle` can look up the transaction that created a cell.

The optional [registry API](crates/cid-backend-daemon/src/registry_api.rs)
checks new registrations through `CkbRpc`, persists changes and queues
[worker updates](crates/cid-backend-core/src/worker_commands.rs) for the next tick.

<details>
<summary>View the compact component overview</summary>

![The registry supplies the digest loop with Processes. The loop scans the indexer and schedules workers that run embedded SSRI and submit transactions to a CKB node.](docs/architecture.svg)

</details>

## One round for a registered Process

A **tick** is one pass through the registry. It starts by applying registry
updates, checking the chain tip and pending transactions, and refreshing
[code dependencies](crates/cid-backend-core/src/code_deps.rs). Each eligible
Process then gets its own **round**. The four phases below expand arrows
**3–9** in the architecture diagram. Read them from top to bottom.
The middle lane calls the Process on the left and CKB services on the right.

![One round resolves state and code, plans the scan, handles chunks and assembles a transaction. A worker checks it before submission. Later ticks verify confirmation.](docs/one-round.svg)

### What carries over between steps?

1. **Resolve and plan.** The [resolver](crates/cid-backend-core/src/process.rs)
   requires exactly one indexed state cell and checks it against the node.
   Its lock must reference the registered code and bind the configured CID
   identity. `Process.new_context` starts fresh each round. `Process.batch`
   returns `max_intentions`, `order` and `handle_size` before scanning starts.
   `handle_size` is the throughput of one `Process.handle` call. `max_intentions`
   stays on the plan wire and does not cap the tick.
2. **Scan and route.** The [scanner](crates/cid-backend-core/src/scan.rs)
   follows the Process’s cursor in ascending or descending order. It matches
   the CID lock and `process_type_hash` and records each cell’s confirmation
   height. A tick keeps paging that Process’s live Intents until the indexer
   is exhausted, `Process.handle` returns `assemble = 1`, or a safety cap
   (pages, time, memory) stops the scan. A safety stop with `assemble = 0`
   saves the cursor for the next tick and skips assembly. Because cursors mark
   page boundaries, the first page with matching Intents can exceed the memory
   budget. The worker handles it in chunks before stopping or finishing the scan.
   An empty feed or an occupied state ends the round.
3. **Handle and assemble.** The [worker](crates/cid-backend-core/src/process_batch.rs)
   passes each chunk and the last successful context to `Process.handle`.
   Handle stdout must be an exact two-field Molecule table
   `HandleResult { context, assemble }`. Invalid stdout aborts the batch.
   `assemble = 0` continues scanning; `assemble = 1` stops and assembles with
   that context. Failed chunks leave that context unchanged. If a returned
   context exceeds the argument size limit, the worker stops the batch. After
   a full scan, or after an early assemble flag, `Process.assemble` can query
   live cells through
   [RpcHostQuery](crates/cid-backend-core/src/host_query.rs). It returns a
   transaction or `None`. The daemon leaves skipped cells live without
   issuing automatic refunds.
4. **Check and submit.** The worker merges code dependencies, attaches
   confirmation headers for spent Intentions, checks the transaction and
   adjusts the fee for its final size. Node preflight uses `test_tx_pool_accept`
   and falls back to `estimate_cycles` only if that method is unavailable.
   A failed preflight stops submission. After `send_transaction`, an uncertain
   result is [tracked by the local transaction hash](crates/cid-backend-core/src/submit.rs).

If the transaction spends the Process state, it must recreate the state
with the same lock and type hash. Additional funding inputs must be live
and cannot include an Intention outside the round or another Process state
bound to this CID deployment.

### How do workers coordinate?

The loop can plan the next Process while a worker handles the previous
batch. Each worker keeps its own scan cursor and pending transactions.
The loop collects worker reports in the current tick. On later ticks,
it checks the inclusion block and confirmation depth with the CKB node.

<details>
<summary>Payment test and duplicate Intentions</summary>

### Example payment

Suppose Alice has locked **600 CKB** for Bob using the example Process.
Alice can go offline after creating the Intention. The sequencer finds it,
runs the Process to build Bob’s payment, and submits the transaction.
In the [embedded SSRI test](crates/cid-backend-core/src/ssri.rs#L375-L536), the
Process state starts with 500 CKB. The transaction recreates it with
500 CKB minus the fee, so Bob receives all 600 CKB. CKB runs the CID
and Process verification code to validate the spend.

The **state** Type ID identifies the Process instance Alice chose. Its
type script hash is the `process_type_hash` in her Intention. The **code**
Type ID identifies the executable referenced by the state cell’s lock.
Several Process instances can share the same code.

**What if Alice creates two identical Intentions?** The scanner keeps both
outpoints. The example Process can see both in `handle`, but selects only
one for this transaction. The other remains live for a later scan. The
[transaction checks](crates/cid-backend-core/src/assemble.rs) reject any
proposal that spends both members of the same CID lock group.

</details>

## Run the daemon

### 1. Build and configure

Use [stable Rust](rust-toolchain.toml), a CKB node with indexer access, and
a deployed CID lock and Process. The live Process must implement all four
SSRI methods above. [Cargo.toml](Cargo.toml) pins the shared crates and
[interface](https://github.com/CKBCID/ckb-common-intention-dispatch/blob/9259c677a84ac075392e264b93b6573a180cefcf/docs/ssri-backend-interface.md).
Older deployments that only support `Process.filter`, `batch` and `assemble`
are incompatible.

```bash
cargo build --locked -p cid-backend-daemon
cp examples/cid.network.toml.example cid.toml
```

Replace the placeholders in [the template](examples/cid.network.toml.example)
with values for your network. The [testnet example](examples/cid.testnet.toml)
uses the public CID TYPE_ID. Verify its live code and the registered
Process before starting the daemon.

| TOML section | What to supply |
| --- | --- |
| `[network]` | Set `genesis_hash` and enable `validate_genesis` to check the chain at startup. The `name` is a log label. |
| `[rpc]` | Set `url` to the node’s JSON-RPC endpoint. Set `indexer_url` if the indexer runs separately. |
| `[cid_lock]` | Use the CID **code** cell’s 32-byte Type ID arguments for `type_id_args`. Optional `type_id` checks the derived script hash. |
| `[[cell_deps]]` | Add extra script dependencies, such as xUDT when processing tokens. |
| `[registry]` | Choose a writable `path` for this network. Defaults to `data/process-registry.json` with a limit of 64 entries. |
| `[loop]` | Set positive values for `poll_interval_secs` and `confirmation_depth`. The template uses 5 seconds and 24 confirmations. |
| `[observe]` | Set `api_bind` for registration and optionally `health_bind` for monitoring. |

### Orderbook testnet assets

DOSOPEOPLE, STT, BTTT and ABC use the same xUDT code Cell as the Data1
deployment. Keep the `[[cell_deps]]` entry in the testnet example for output
0 of `0xbf6fb538763efec2a70a6a3dcb7242787087e1030c4e7d86585bc63a9d337f5f`.
That outpoint is static. After an xUDT code migration, replace it with the
live cell whose type script is TYPE_ID
`0x25c29dc317811a6f6f3985a7a9ebc4838bd388d19d0feeecf0bcd60f6c0975bb`
(args `0x44ec8b96663e06cc94c8c468a4d46d7d9af69eaf418f6390c9f11bb763dda0ae`).
Their scripts reference the code by that TYPE_ID.
The [CID v0.1.5](https://testnet.explorer.nervos.org/transaction/0xaf8b5f1097dcbd4686156ffad14f68827d2423e1c8d187ba193627141aab98fb)
and [Orderbook v0.1.1](https://testnet.explorer.nervos.org/transaction/0x929d76973fb13252313a6fa393917b8b5487d992af4b0ac527466230757f4ddd)
migrations preserved their code TYPE_IDs. The existing testnet CID binding
still applies. For the [four-market State](https://testnet.explorer.nervos.org/transaction/0x3666ac9581e62687fbd5e69bfcc7baa7b46d379d1b98036a5c99b39c3bf58492),
the registration body takes the two TYPE_ID argument values below.

```json
{
  "identity_type_id_args": "0x979a69d6528b0825c792308096a34b1b98aac2bb2281663f14efa947178dae32",
  "code_type_id_args": "0xfc489482f0bdcbc0837dddaccf8d4380faf2504de839af3019e3fe1202efd4c5"
}
```

The resulting State script hash is `0xaa550aa78a4fc20d91beccf43069edbe0cd487188996e6c9c224fc7798796c16`.

The backend passes the 8-decimal amounts as raw integers. Exact refund
assembly retains the entire type script, data and capacity. The current
handle/assemble worker leaves skipped orders live. A user can reclaim
a timed-out order with the matching live State Cell as a dependency.

### Registry access

**Keep the registry API on loopback.** It has no authentication. Anyone
who can reach it can register or disable Processes. Public binding requires
explicit opt-in. The template uses `127.0.0.1:9101`.

```bash
cargo run --locked -p cid-backend-daemon -- --config cid.toml
```

`--config` takes precedence over `CID_CONFIG`. Nonempty `CID_*` environment
variables override individual file settings. With neither path set, the
daemon reads the environment alone. See the [configuration parser](crates/cid-backend-daemon/src/config.rs)
for the full list.

### 2. Register an existing Process

An empty registry gives the sequencer no work. In a second terminal, save
the following as `process.json`, replacing both placeholders with the
32-byte hex arguments of the respective `TYPE_ID` scripts. The contract
CLI’s `create-process` output also includes this object as `registry_post`.
Wait for the state cell to be live before registering it.

```json
{
  "identity_type_id_args": "0x<PROCESS_STATE_TYPE_ID_ARGS>",
  "code_type_id_args": "0x<PROCESS_CODE_TYPE_ID_ARGS>"
}
```

```bash
curl -fsS -H 'Content-Type: application/json' --data-binary @process.json \
  http://127.0.0.1:9101/v1/processes
curl -fsS http://127.0.0.1:9101/v1/processes
```

Registration checks that the indexer finds exactly one matching state
cell, that the node confirms it, and that its lock references the registered
Process code and configured CID identity. It does not test the SSRI methods.
Use the returned `identity_type_hash` to inspect or disable one Process
with `GET` or `DELETE /v1/processes/{identity_type_hash}`.

### 3. Check progress

Watch for `submit.ok`, then `pending.committed` and `pending.settled`. The
[confirmation logic](crates/cid-backend-core/src/digest_loop.rs) verifies
the canonical block hash and counts the commit block as confirmation one.
An ambiguous send is tracked by the locally calculated transaction hash.
If a pending transaction drops, its live inputs become eligible again.

Registrations survive restarts. Scan cursors, pending transactions and
rejection records live in memory. A restarted daemon scans from the
beginning and can encounter a transaction that is still in the pool.

For [monitoring](docs/observability.md), uncomment
`health_bind = "127.0.0.1:9100"` under `[observe]` or set `CID_HEALTH_BIND`
before startup. `/healthz` detects a stalled digest loop. `/readyz` also
requires a successful scan and at least one worker, with every worker
healthy. Empty scans on healthy workers are fine. Use `/stats` for the
readiness reason and per-Process state, and `/metrics` for Prometheus.
Both expose RPC latency and errors, transaction outcomes and confirmation
times, SSRI failure categories and the Intention backlog. Monitoring adds
a periodic background Indexer scan for the backlog. A missing sample is
reported as unavailable. See the [metric definitions and queries](docs/observability.md#rpc).

The [Grafana dashboard](monitoring/grafana/cid-backend.json) and
[Prometheus alerts](monitoring/prometheus/cid-backend.rules.yml) use the
`cid-backend` scrape job. Follow the [setup and alert runbook](docs/monitoring.md)
to connect a data source, test rules and configure notifications.

Set `observe.tick_timeout_secs` or `CID_TICK_TIMEOUT_SECS` to allow enough
time for one round (default 60 seconds). The daemon allows the normal
poll interval in addition to this budget between completed ticks.

## Tests

The default suite uses [FakeRpc](tests/src/fake_rpc.rs) and local HTTP
mocks. It needs no running CKB node.

```bash
cargo test --locked --workspace
```

To run the real Process binary in CKB-VM, install Git, Make, Python 3 and
Clang 18 (or set `CLANG` to a RISC-V capable Clang). The
[build script](scripts/build-cid-process-example.sh) fetches the pinned
source, adds the Rust RISC-V target and puts the executable in
`tests/fixtures/cid_process_example`.

```bash
./scripts/build-cid-process-example.sh
cargo test --locked -p cid-backend-core -- --include-ignored --nocapture
cargo test --locked -p cid-backend-tests vertical_embedded_ssri -- --nocapture
```

`CID_PROCESS_EXAMPLE_PATH` overrides the test fixture location. The running
daemon always loads its Process binary from the chain.
