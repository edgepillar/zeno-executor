# A domain on an STF worker

This branch is a prototype. It is not a proposal to merge, and nobody has reviewed it. It runs a domain of release 0.1.1 on the STF worker of [zeno-wasm-instrument](https://github.com/edgepillar/zeno-wasm-instrument/tree/main/worker), a Rust program that executes the inputs and holds the state. The boundary between the two is the one zeno-docs decided in [R13](https://github.com/Zeno-L2/zeno-docs/blob/main/research/proving/R13-stf-worker-boundary.md) and states in [EXECUTOR.md § 3](https://github.com/Zeno-L2/zeno-docs/blob/main/phase-2/EXECUTOR.md). Ticket E02-06 is to build this side of it. The prototype shows what that takes, and where the documents leave something open.

To use it, set `workers[].stfWorkerBinary` to the path of `zeno-wasm-worker`. A domain directory is of one kind for good: start with an empty one. The program refuses the network `mainnet`.

## What changes

| Part | Without an STF worker | With one |
|---|---|---|
| Executing an input | `plugins/wasm` in the domain worker | `internal/stfworker` sends it to the child process. `internal/batch/stf.go` checks the answer against the receipt and the bundle it builds from it |
| Withdrawal caps | amounts, at the momentum of the receive | the momentum's header and a proof per asset, at the momentum of the send, as SPEC § 21.9 asks. The supervisor reads them (`CapProofRequest`), and the STF worker checks them. A read that fails is tried again while the STF worker waits, since a new start repeats every read since the durable root |
| State | in memory, a snapshot per commit | `state/`, which only the STF worker opens |
| Restart | loads the cursor's snapshot | the STF worker is at its last durable root. The domain worker applies the batches after it again, up to the cursor |
| Following another member's batch | puts the records of its own batches together anew | applies the inputs again, because the STF worker has a root only where a batch ended |

Everything else is as before: the follower, the rules that close a batch, bundles, the cursor, the supervisor and the gateway.

## Where the documents leave something open

1. **A restart must cut the same batches again.** EXECUTOR.md § 9 has batches that are applied but not accepted cut anew. One of them may be on its way to Settlement. If it is accepted then, and the new one ends elsewhere, § 4 calls that a consistency fault, since the batch names this executor's own pillar. So the domain worker applies each batch again up to the last input in its record. The same batch comes out.
2. **A durable root needs a position.** At `Hello` the domain worker compares the STF worker's root with its cursor. A root does not say which batch it belongs to, because a state can come back, and not where on L1 the inputs after it begin. So the domain worker moves the durable root only to a position it has committed, and writes down which one before it sends `Accept` (`stf.json`). After a crash in between, the STF worker is at that position or at the one before.
3. **The durable root has to stay behind.** `-rollback-reorg` (EXECUTOR.md § 9) goes back to a state at or below the fork parent, and the STF worker has none before its durable root. The reorg can also take back that a batch was accepted. So the durable root, and the acceptance of its batches, stay at least `confirmationDepth` momenta below the cursor. That is enough for one reorg. Its rollback moves the cursor back, and another reorg before the executor is where it was can go below the durable root. A rollback then starts the STF worker over from genesis, as it does without an STF worker when no snapshot is old enough. If such a reorg only takes back an acceptance the durable root rests on, there is nothing to roll back, and the domain halts and has to re-sync.
4. **The end of either process.** The domain worker has to watch for the STF worker's exit also while it waits for the next momentum and asks nothing.
5. **A large state loads silently.** § 8 wants progress for every 8 MiB loaded, and R13 has no frame for it. The STF worker sends `Progress` before `Hello` and `Accepted`.
6. **Who submitted a batch?** § 4 applies an accepted batch with its submitter's address. Settlement's entry has only the pillar's name (SPEC § 13), and a pillar can change its address. For a batch from outside the set the name is empty. The WASM runtime does not use the submitter, so the prototype passes its own address.

## Tests

- `runtime/stf_world_test.go` runs an executor over random chains. Contracts are deployed, called, paid and withdrawn from, and the `runtimeConfig` and the caps change. Settlement accepts this executor's batches or those of another member. On the way the executor restarts, the STF worker is killed, and reorgs take back momenta and accepted batches. In the end the executor must have exactly the accepted batches. The expected ones come from the Go STF. `STF_WORKER` names the program, `STF_WORLDS` says how many chains, `STF_REORGS` how likely a reorg is at each step, and `STF_GO=1` runs the same with the Go STF.
- With `STF_WORKER` set, the other tests of `runtime` run on it too, except those that look at the Go domain or at snapshots.
- `TestSTFWorkerIsIsolated` in `worker` starts the pair as the supervisor does on a host that enforces isolation. The STF worker has the uid, the cgroup and the empty network namespace of its domain worker, no capabilities and no other descriptor, and neither process outlives the other. The program's path must be one that the worker's uid can reach and run.
- `scripts/devnet-test.sh` with `STF_WORKER` set runs the devnet test with both executors on it, and the gateways simulate with it.
