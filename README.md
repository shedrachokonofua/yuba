# yuba

**The thin, multiplayer skin on top of OpenTofu and NixOS.**

> *Yuba* (湯葉) is the thin, delicate skin that forms on top of heated soy milk before it becomes tofu. `yuba` sits lightly on top of your existing OpenTofu stacks—without replacing your HCL, your state backend, or your providers.

[![Status: Alpha (v0.1.0)](https://img.shields.io/badge/status-alpha%20v0.1.0-blue)](#status--roadmap)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-green)](LICENSE)
[![Go](https://img.shields.io/badge/go-1.24%2B-00ADD8)](https://go.dev)

---

## The Problem in 5 Lines

You manage infrastructure from multiple laptops, parallel git worktrees, a CI/CD pipeline, and AI coding agents—all targeting the same state.

1. Remote state locks only stop two applies from corrupting `.tfstate` at the same second.
2. **They do not stop Laptop B (or Worktree 2, or an agent) from applying a stale tree and silently reverting Laptop A's live work.**
3. Moving everything to a slow CI runner kills your local iteration loop, while running a TACO server usually means parking long-lived cloud admin credentials on a persistent VM.

`yuba` fixes all three with **one static Go binary**, **no extra servers or databases to operate**, and **no rewrite of your existing OpenTofu or NixOS repos**.

```console
# Laptop A — edit a stack, plan, approve, and close your laptop lid
$ yuba apply
stack: apps  mode: patch  runner: runner.acme.internal (ssh)
✓ lease acquired (fence #42) · mainline 23de6930 is ancestor of HEAD
✓ plan complete (sha256:8f41c9…) — 0 to add, 2 to change, 0 to destroy
  ~ helm_release.api      (last: 23de6930 · dev-mbp/main · 2h ago)
  ~ kubernetes_manifest.np

Mint apply credentials and apply this patch? [y/N]: y
✓ apply credentials forwarded · run r_9k2m started (detached)
  …applying… (close your laptop lid — the run keeps going)

# Laptop B — two minutes later, re-attach byte-exact from another machine
$ yuba runs tail r_9k2m
✓ apply complete in 8.4s · ledger updated (run r_9k2m · mainline b21ca2bf)
```

And if Laptop B tries to apply from a stale checkout before pulling:

```console
$ yuba apply
✗ blocked on stack `apps`
  HEAD (0d22aa1d) does not contain last mainline commit b21ca2bf.

  Live work you would revert:
    • b21ca2bf (14m ago · dev-mbp/main):
        - helm_release.api
        - kubernetes_manifest.np

  Next: `git pull --rebase && yuba apply`
        (or `yuba apply --ack-revert=helm_release.api` for an intentional rollback)
```

---

## Table of Contents

- [What yuba Is (and Is Not)](#what-yuba-is-and-is-not)
- [Quickstart (5 Minutes, Local First)](#quickstart-5-minutes-local-first)
- [CLI Reference](#cli-reference)
- [Core Concepts](#core-concepts)
- [Safety Invariants](#safety-invariants)
- [Architecture & Remote Execution](#architecture--remote-execution)
- [Configuration Reference (`yuba.yml`)](#configuration-reference-yubayml)
- [Engine Adapters & Capability Matrix](#engine-adapters--capability-matrix)
- [Credential Helper Protocol](#credential-helper-protocol)
- [CI/CD Integration](#cicd-integration)
- [AI Agents & MCP](#ai-agents--mcp)
- [Threat Model](#threat-model)
- [Break-Glass Recovery](#break-glass-recovery)
- [Comparison](#comparison)
- [Inspirations & Credits](#inspirations--credits)
- [Status & Roadmap](#status--roadmap)

---

## What yuba Is (and Is Not)

**`yuba` IS:**
- A **multiplayer coordination layer** (git ancestry guard, fenced leases, WIP handoff, redacted audit history) backed by a few JSON objects in an S3 bucket you already have.
- A **plan-JSON safety gate** with `patch` (default, blocks deletes/replaces) and `reconcile` (strict `main` parity) modes.
- A **lightweight remote execution runner over SSH + `systemd`** with phase-split credentials and disconnect-safe runs.
- A **unified CLI and read-only MCP surface** across OpenTofu, NixOS, goose and VyOS.

**`yuba` IS NOT:**
- **Not a state backend** — OpenTofu keeps reading and writing its own `.tfstate` directly.
- **Not a policy engine** — use OPA/Conftest/Kyverno for compliance rules; `yuba` enforces operational safety gates (`delete`/`replace`/`protect`).
- **Not a PR comment bot or web UI** — it's a terminal-first binary that also runs cleanly inside GitLab CI and GitHub Actions.
- **Not a scheduler or pull-based GitOps controller** — if you want continuous Kubernetes reconciliation, pair `yuba` (for substrate/identity/cloud) with Flux or Argo CD, or run `yuba reconcile` in CI.

---

## Quickstart (5 Minutes, Local First)

You don't need a remote runner to start. Everything works locally on day one.

### 1. Install

```bash
go install github.com/shedrachokonofua/yuba/cmd/yuba@latest
```

Or add the flake input in Nix:

```nix
inputs.yuba.url = "github:shedrachokonofua/yuba";
```

### 2. Initialize & verify your environment

```bash
# Scaffold yuba.yml in your repository root
yuba init

# Verify OpenTofu version, lockfile platforms, S3 conditional PUT (412 probe), and git remote
yuba doctor
```

### 3. Plan, apply, and inspect

```bash
# Preview changes, provenance, and any revert/WIP conflicts
yuba plan

# Apply safely in patch mode (blocks delete/replace unless explicitly allowed)
yuba apply

# Check status across every stack in your repo
yuba status
```

Once local runs feel natural, add a `runners:` entry to [`yuba.yml`](#configuration-reference-yubayml) to turn on disconnect-safe remote runs over SSH.

---

## CLI Reference

Every operational verb takes an **optional positional `[stack]`**. Omit it and `yuba` infers the affected stack(s) from `cwd`, then from your git diff against mainline. If no stack watches one of the changed files, `plan`, `apply` and `reconcile` refuse and list those files: name the stacks, or pass `--changed` to select from the ledger. With no changed files they cover every stack.

| Command | Purpose |
|---|---|
| `yuba plan [stack]` | Preview diff, resource provenance, and revert/WIP warnings without mutating. `--json FILE` also writes address, type, kinds, actions and changed attribute names, without values. |
| `yuba apply [stack]` | Apply in **patch mode** (default: blocks deletes/replaces unless `--allow <addr>`). Auto-detects dirty/unpushed trees as WIP. |
| `yuba reconcile [stack]` | Strict full-parity converge from a clean detached worktree of `origin/main` (allows deletes, clears resolved WIP debt). |
| `yuba status` | Overview of every stack: last mainline SHA, last applied SHA, active leases/WIP, and out-of-band state drift. |
| `yuba resume [stack]` | Fetch another laptop's active WIP snapshot from `refs/yuba/wip/<stack>` onto your current worktree. |
| `yuba wip drop [stack]` | Explicitly release a stale WIP lease. |
| `yuba runs [list\|show\|tail\|approve\|cancel]` | Inspect, re-attach byte-exact, approve from another machine, or gracefully cancel remote runs. |
| `yuba mcp` | Start the read-only Model Context Protocol server for AI coding agents. |
| `yuba doctor` | Verify S3 conditional PUT support (`If-Match` 412 probe), lockfile platforms, runner reachability, and mirror safety. |
| `yuba ledger repair [stack]` | Accept the inspected live state after a break-glass raw `tofu` apply or an interrupted run. Keeps the interrupted run's receipts. |

---

## Core Concepts

### Stack & Engine
A **stack** is an independent unit of deployment (an OpenTofu root, a NixOS flake target set, a goose migration directory, or a VyOS router) with its own ledger, lease, credential bindings, and optional `depends_on` edges. When a change touches multiple stacks (e.g., `core` → `apps`), `yuba` **interleaves** execution in DAG order: `plan core → apply core → plan apps → apply apps`, stopping on the first failure.

### Split S3 Ledger (No Server, No Database)
Coordination lives in a few small JSON objects inside an S3 bucket you already own, namespaced by `repo_id`:

```text
s3://<bucket>/<prefix>/<repo_id>/<stack>/
├── lease.json          # Active critical-section lock (If-None-Match / If-Match + monotonic fencing token)
├── head.json           # Small CAS-updated pointer: last_mainline_sha, state fingerprint, active WIP, intent
└── runs/
    └── r_<id>.json     # Immutable run records (If-None-Match: *) with redacted summaries & provenance
```

- **Fenced lease:** OpenTofu's own lock only covers a single `plan` or `apply` command and releases in between. `yuba` holds one S3 CAS lease with a **monotonic fencing token** spanning `plan → approve → apply → ledger write`. Every ledger write validates the fence, so a stalled laptop waking from sleep after lease expiry cannot overwrite newer results.
- **Out-of-band detection:** For S3-backed OpenTofu stacks, `yuba` fingerprints `.tfstate` using a cheap `HEAD` request (`VersionId` when versioning is enabled, else `ETag`)—detecting raw break-glass `tofu` applies without downloading KMS-encrypted state.
- **Crash-safe provenance:** Before running `apply`, `yuba` writes an intent record to `head.json`; during `apply`, it consumes `tofu apply -json` events so even a partial failure records every resource that actually changed.

### Mainline vs. Auto-WIP
- **Mainline apply:** Clean tree whose `HEAD` is pushed and contains `origin/main`. Updates `last_mainline_sha` and clears any WIP lease you held.
- **Auto-WIP:** If your working tree is dirty or unpushed, `yuba apply` automatically claims a visible WIP lease (with owner, worktree, age, and TTL), snapshots your exact tracked + untracked-non-ignored tree via a temporary `GIT_INDEX_FILE` (never mutating your git index or `HEAD`), runs your configured secret scanner (`gitleaks`, heuristic) on the diff, and pushes the snapshot to a hidden ref (`refs/yuba/wip/<stack>`).
  - **Invariant:** the snapshot tree pushed to `refs/yuba/wip/<stack>` is the **exact** tree bundled for execution and restored by `yuba resume`.
  - **Auto-clear:** once `main` contains everything the WIP snapshot changed in the stack's paths, the lease clears automatically, also when other changes to the stack landed meanwhile. A conflict, a reverted change or missing history (a shallow clone) keeps the lease, and the error says which.
  - **`last_mainline_sha` is tracked separately from WIP**, so an active WIP lease on one machine never permanently wedges ancestry checks for everyone else.

### Gate Modes: `patch` vs. `reconcile`
Inspired by `formae`:
- **`yuba apply` (`patch` mode, default):** Evaluates `tofu show -json` against the saved plan. Blocks any `delete`, `replace` (`["delete","create"]` or `["create","delete"]`), or `forget` unless explicitly passed `--allow <addr>` or matched by `allow_replace` (e.g., `terraform_data` / `null_resource`).
- **`yuba reconcile`:** Runs from a clean detached worktree of `origin/main`. Deletions and replacements are allowed; clears resolved WIP and targeted-apply debt.
- **Optional 2-phase fast plan (`--fast`):** Runs `tofu plan -refresh=false -json` to identify changed addresses (handling `locals {}`, `for_each`, and local `inputs` accurately without HCL AST guesswork), writes a `-target-file` (OpenTofu ≥ 1.10), then executes a refreshed targeted plan. Automatically falls back to a full plan on deletes/replaces, `import`/`moved`/`removed` blocks, or provider/bootstrap changes, and marks `targeted: true` in `status` until reconciled.

---

## Safety Invariants

Every invariant has an explicit, auditable bypass—and **every bypass is permanently recorded in the immutable `runs/<id>.json` record**.

| Invariant | Enforced By | Explicit Bypass |
|---|---|---|
| No silent revert of mainline work | `git merge-base --is-ancestor <last_mainline_sha> HEAD` | `--ack-revert=<addr>` |
| No overlapping applies across machines/CI | S3 CAS `lease.json` with monotonic fencing token | `yuba wip drop` / `--take` (after lease check) |
| No accidental destructive apply during iteration | Plan-JSON gate in `patch` mode (blocks delete/replace/forget) | `--allow=<addr>` or `yuba reconcile` |
| No runner self-destruction | `run: local` on bootstrap stacks + `gate.protect` address globs | Local break-glass (`--local`) |
| No silent out-of-band state drift | S3 `HEAD` `VersionId`/`ETag` vs `head.json` | `yuba ledger repair` |
| No toolchain downgrade | Ledger records engine version; refuses older binary than last writer | `--allow-downgrade` |
| No credential expiry mid-apply | Checks every credential helper's `expires_at` ≥ stack `max_duration` | `--ignore-ttl` |
| No unapproved remote write creds | Phase-split credentials: write creds minted only upon `approve` | None (protocol invariant) |

---

## Architecture & Remote Execution

### Component Overview

```mermaid
flowchart LR
    subgraph Clients["Clients (zero long-lived runner creds)"]
        L1["Laptop 1 / Worktree A"]
        L2["Laptop 2 / Worktree B"]
        CI["CI/CD (GitLab / GitHub)"]
        AG["AI Agents (yuba mcp, read-only)"]
    end

    subgraph Runner["Optional Remote Runner (Linux + systemd)"]
        SSH["sshd ForceCommand: yuba runner ssh\n(ExposeAuthInfo yes -> cert KeyId)"]
        UNIT["yuba-run@<id>.service\n(Type=notify, DynamicUser=yes,\nPrivateTmp=yes, noswap tmpfs)"]
        CACHE["Read-only filesystem_mirror\n(populated by yuba-cache-fill)"]
        LOG["/run/yuba/runs/<id>/output.log\n(tmpfs, byte-exact ANSI)"]
    end

    subgraph Storage["Existing S3 Bucket (No DB)"]
        LEDGER["yuba/<repo>/<stack>/{lease,head,runs/*}"]
        STATE["OpenTofu .tfstate\n(touched only by tofu)"]
    end

    L1 & L2 & CI -->|"SSH (short-lived cert)\nlength-prefixed frames"| SSH
    SSH -->|"polkit: start/stop yuba-run@*\ncontrol.sock (SO_PEERCRED)"| UNIT
    UNIT --> CACHE
    UNIT --> LOG
    UNIT -->|"S3 CAS (If-Match + fence)"| LEDGER
    UNIT -->|"OpenTofu / NixOS / goose / VyOS"| STATE
    AG -->|"read-only ledger queries"| LEDGER
```

### Remote Run Sequence (Phase-Split Credentials + Disconnect Safety)

No HTTP daemon, no OIDC server, no Postgres—just a shipped hardened systemd template unit ([`deploy/systemd/yuba-run@.service`](deploy/systemd/yuba-run@.service)) behind `sshd ForceCommand` and a per-run Unix control socket checked via `SO_PEERCRED`.

```mermaid
sequenceDiagram
    autonumber
    participant C as Laptop (yuba CLI)
    participant S as sshd -> yuba runner ssh
    participant U as yuba-run@<id> (supervisor)
    participant L as S3 Ledger

    Note over C: Mint READ-ONLY plan creds
    C->>S: submit{proto:1, hdr, plan_creds, src.tar}
    S->>U: systemctl start yuba-run@<id> (Type=notify)
    U-->>S: READY=1 (control.sock listening)
    S->>U: push bundle + plan_creds via control.sock (SO_PEERCRED)
    Note over U: Store creds in RAM (MADV_DONTDUMP) / noswap tmpfs
    U->>L: acquire lease.json (If-None-Match, fence #N)
    U->>U: tofu init (ro mirror) -> plan -out=plan.bin -> gate on plan JSON
    U-->>C: stream output.log + redacted summary{addrs, actions, sha256(plan.bin)}
    Note over U: State = AWAITING (TTL 15m) · DROP plan creds

    Note over C: Human reviews redacted summary & presses [y]
    Note over C: Mint WRITE apply creds ONLY NOW
    C->>S: approve{plan_sha, apply_creds}
    S->>U: forward via control.sock
    Note over U: CAS AWAITING -> APPLYING iff plan_sha matches
    U->>L: write intent (If-Match + fence #N)
    U->>U: tofu apply -json plan.bin

    Note over C: Laptop lid closes — SSH drops, unit keeps running!
    Note over C: Another laptop runs `yuba runs tail <id>` -> attach(offset=N)
    U->>L: write immutable runs/<id>.json + update head.json + release lease
    Note over U: Exit -> RuntimeDirectory & PrivateTmp wiped automatically
```

### Run State Machine

```mermaid
stateDiagram-v2
    [*] --> PLANNING
    PLANNING --> AWAITING : plan ok & gate passed (plan creds dropped)
    PLANNING --> FAILED : error / gate blocked
    PLANNING --> CANCELLED : user cancel
    AWAITING --> APPLYING : approve(matching plan_sha + write creds)
    AWAITING --> EXPIRED : approval_ttl elapsed
    AWAITING --> CANCELLED : user cancel
    APPLYING --> SUCCEEDED : apply ok & ledger finalized
    APPLYING --> FAILED : apply error (partial provenance recorded)
    APPLYING --> CANCELLED : graceful SIGINT
    SUCCEEDED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
    EXPIRED --> [*]
```

### Hardened Runner Setup

`yuba` ships [`deploy/systemd/yuba-run@.service`](deploy/systemd/yuba-run@.service) (plus a NixOS module) so you review the security boundary once instead of assembling `systemd-run` flags at runtime:

- **Dedicated `yuba` SSH user** with `ForceCommand /usr/bin/yuba runner ssh` and a polkit rule allowing start/stop **only** of `yuba-run@*.service` (never root SSH).
- **`ExposeAuthInfo yes`** in `sshd_config` so `yuba runner ssh` extracts the real SSH certificate `KeyId` from `$SSH_USER_AUTH` for actor attribution.
- **No `--setenv` or `SetCredential=`** (which leak secrets via D-Bus / `systemctl show`). Secrets travel exclusively over the `SO_PEERCRED`-verified `control.sock`.
- **Byte-exact tmpfs output log** (`StandardOutput=append:/run/yuba/runs/%i/output.log`, opened by PID 1): never written to persistent disk, never truncated by `journald` `LineMax` or rate limits, and never accidentally shipped by host log shippers. `journald` receives structured audit metadata only (`YUBA_RUN_ID`, actor, SHA, outcome).
- **Provider cache:** populated out-of-band by a static-user `yuba-cache-fill` unit into a read-only OpenTofu `filesystem_mirror`; each run gets its own `TF_DATA_DIR` inside `PrivateTmp` (avoiding unsafe concurrent writes to a shared `plugin_cache_dir`).
- **Requirements:** Linux kernel ≥ 6.4 for `tmpfs` `noswap` (on older kernels, use encrypted swap/zram) and systemd ≥ 238 (`TemporaryFileSystem=`, `DynamicUser=`).

### Data Lifecycle Table

| Artifact | Location | Lifetime | Notes |
|---|---|---|---|
| Plan-phase credentials | Supervisor RAM (`MADV_DONTDUMP`); file creds on `:noswap` tmpfs | Dropped on entering `AWAITING` | Read-only scope |
| Apply-phase credentials | Same | From `approve` until unit exit | Do not exist anywhere before human approval |
| `plan.bin` | Unit `PrivateTmp` | Ends when unit stops | Contains sensitive values; optionally encrypted per-run via OpenTofu `TF_ENCRYPTION` (merges with repo `encryption {}` blocks) |
| Full plan JSON | Runner memory only | Unit lifetime | Never transmitted back to client, ledger, or MCP |
| Live output log | `/run/yuba/runs/<id>/output.log` (tmpfs) | Until `yuba-gc.timer` or reboot | Mode `0640` (`root:yuba`); byte-exact ANSI |
| Audit metadata | `journald` | Host journal retention | Metadata only (`YUBA_RUN_ID`, actor, SHA, result)—no stdout |
| Run record | S3 `runs/<id>.json` | Permanent | Redacted summary (addresses + actions + provenance) only |

### Cancel Semantics (`KillMode=mixed`)

Sending `SIGTERM` to the whole cgroup kills OpenTofu and all provider plugins simultaneously, risking corrupted or stranded state. Instead:

- `yuba runs cancel <id>` — supervisor sends **one `SIGINT`** to OpenTofu (graceful stop, persists completed state).
  A NixOS apply stops too: the host rolls back, or keeps a promotion it already finished, and the run records which. A verified rollback closes the run as failed.
- `yuba runs cancel --force <id>` — sends a **second `SIGINT`**.
- `yuba runs cancel --kill <id>` — runs `systemctl stop` (`KillMode=mixed` escalates to `SIGKILL` only after `TimeoutStopSec`).

---

## Configuration Reference (`yuba.yml`)

`yuba` discovers `yuba.yml` by walking upward from `cwd` (override with `YUBA_CONFIG`). Commands are strict argv arrays (no implicit shell interpolation), only `${ENV}` expansion is allowed, unknown keys fail validation, and [`schemas/yuba.schema.json`](schemas/yuba.schema.json) provides full IDE autocompletion.

See the complete fictional-org example in [`examples/acme/yuba.yml`](examples/acme/yuba.yml):

```yaml
# yaml-language-server: $schema=https://raw.githubusercontent.com/shedrachokonofua/yuba/main/schemas/yuba.schema.json
version: 1
repo_id: acme-infra

ledger:
  backend: s3
  bucket: ${YUBA_LEDGER_BUCKET}
  prefix: yuba/
  sse_kms_key_id: ${YUBA_LEDGER_KMS_KEY}

git:
  remote: origin
  mainline: main
  wip:
    ref_prefix: refs/yuba/wip/
    ttl: 24h
    scan: [gitleaks, protect, --staged, --redact]

credentials:
  aws-ro:
    builtin: aws-sso
    profile: acme-readonly
  aws-rw:
    builtin: aws-sso
    profile: acme-admin
  vault:
    helper: [scripts/yuba-cred-vault]
  ssh:
    builtin: ssh-ephemeral
    sign: [step, ssh, certificate, --no-agent, --not-after=20m]

runners:
  lab:
    ssh: yuba@runner.acme.internal
    toolchain:
      nix: ".#infra"

defaults:
  runner: lab
  approval_ttl: 15m
  approval: require_tty

profiles:
  ci:
    match_env: [GITLAB_CI, GITHUB_ACTIONS]
    runner: local
    approval: auto
    credentials:
      aws-ro: { builtin: aws-oidc, role_arn: ${CI_AWS_PLAN_ROLE} }
      aws-rw: { builtin: aws-oidc, role_arn: ${CI_AWS_APPLY_ROLE} }

stacks:
  core:
    engine: tofu
    dir: tofu/core
    watch: ["tofu/core/**", "config/network.yml"]
    credentials:
      plan: [aws-ro, vault]
      apply: [aws-rw, vault]
    run: local # Bootstrap stack: never executes on remote runner
    max_duration: 45m
    gate:
      allow_replace: ["terraform_data", "null_resource"]
      protect: ["module.runner.*"]
    hooks:
      post_apply:
        - on: client
          run: [scripts/sync-outputs.sh]

  apps:
    engine: tofu
    dir: tofu/apps
    depends_on: [core]
    watch: ["tofu/apps/**"]
    inputs:
      - path: ../acme-charts
        require_clean: true
    credentials:
      plan: [aws-ro, vault]
      apply: [aws-rw, vault]
    max_duration: 30m

  edge-hosts:
    engine: nixos
    flake: ".#nixosConfigurations"
    # build_store: ssh-ng://root@builder   # build there instead of locally
    hosts:
      edge-01:                             # also the flake attribute, unless `attr` is set
        address: root@10.0.0.11
        host_key: ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIExampleExampleExampleExampleExampleExample01
        ssh_ca_fingerprint: SHA256:ExampleExampleExampleExampleExampleExampleE
      edge-02:
        address: root@10.0.0.12
        host_key: ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIExampleExampleExampleExampleExampleExample02
        ssh_ca_fingerprint: SHA256:ExampleExampleExampleExampleExampleExampleE
    watch: ["nix/**"]
    credentials:
      apply: [ssh]
```

> **Hooks explicitly declare `on: client | runner`.** Client-side artifacts (like exporting a local kubeconfig or updating local outputs) run on your laptop after apply instead of vanishing inside a remote tmpfs.

---

## Engine Adapters & Capability Matrix

Every engine implements the same internal interface (`Detect`, `Plan`, `Gate`, `Apply`, `Fingerprint`, `Events`), and `yuba` is explicit about what each underlying tool can and cannot guarantee:

| Guarantee | `tofu` (OpenTofu ≥ 1.10) | `nixos` |
|---|---|---|
| **Approval binds exact execution** | ✅ Saved `plan.bin` (`sha256` verified) | ✅ With `apply_enabled: true`; otherwise `yuba apply` refuses. The plan hash covers each host's ssh key, address, running system, boot default and candidate |
| **Delete / replace gate (`patch` mode)** | ✅ Blocks `delete`, `replace`, `forget` | N/A (the plan lists packages, unit files and other files that differ, by store path name) |
| **Out-of-band drift detection** | ✅ S3 state `VersionId`/`ETag` fingerprint | ⚠️ On plan only: the candidate is compared with the host's `/run/current-system` and system profile. Nothing is compared with the ledger; an unreadable host is reported as unknown |
| **Provenance granularity** | Per resource address (from `apply -json`) | Per host, with a receipt for each phase |
| **Safe cancellation** | ✅ Graceful `SIGINT` ×1 | ⚠️ An interrupted activation rolls back on the host and records the result |
| **Fenced lease & git ancestry guard** | ✅ | ✅ |

---

## Credential Helper Protocol

Modelled on `git-credential`, Docker credential helpers, and AWS `credential_process`, `yuba` keeps vendor auth logic completely out of its core.

A helper is any executable that receives:
- `YUBA_PHASE=plan|apply`
- `YUBA_STACK=<stack>`
- `YUBA_CONTEXT=local|remote|ci`

And writes a single JSON object to `stdout`:

```json
{
  "env": {
    "AWS_ACCESS_KEY_ID": "ASIA...",
    "AWS_SECRET_ACCESS_KEY": "...",
    "AWS_SESSION_TOKEN": "..."
  },
  "files": {
    "oci/config": {
      "content": "[DEFAULT]\n...",
      "mode": "0600",
      "env": "OCI_CLI_CONFIG_FILE"
    }
  },
  "expires_at": "2026-12-11T18:00:00Z"
}
```

- Relative file paths under `files` are materialized strictly inside the run's `:noswap` tmpfs directory, and any referenced `env` variable is automatically rewritten to the materialized path.
- `yuba` refuses to enter `APPLYING` if `expires_at` is shorter than the stack's `max_duration`.
- Built-in convenience helpers (`aws-sso`, `aws-oidc`, `vault-token`, `gcloud`, `ssh-ephemeral`) implement this exact same JSON protocol.
- **Detached SSH:** because forwarded `ssh-agent` sockets die when a client disconnects, `ssh-ephemeral` generates a per-run keypair in memory and signs a short-TTL certificate via your configured CA command.

---

## CI/CD Integration

CI is just another actor—configured through `profiles:` (auto-matched on `GITLAB_CI` or `GITHUB_ACTIONS`), sharing the **exact same S3 ledger and leases** as human laptops.

- **On MR / PR:** `yuba plan` prints the redacted diff + provenance and warns if the branch is behind mainline or blocked by a human WIP lease.
- **On merge to `main`:** `yuba reconcile` converges the stack. If a human holds an active WIP lease whose tree hasn't landed on `main` yet, CI **does not clobber it**—it prints `"blocked by lease <owner> (age <age>)"` and exits with a distinct status code (`12`) so you can retry cleanly once merged.

### GitLab CI Example

```yaml
plan:
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"
  script:
    - yuba plan apps

reconcile:
  rules:
    - if: $CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH
  resource_group: yuba-apps
  script:
    - yuba reconcile apps
```

### GitHub Actions Example

```yaml
- name: Reconcile apps
  if: github.ref == 'refs/heads/main'
  run: yuba reconcile apps
```

---

## AI Agents & MCP

Run `yuba mcp` to expose a **strictly read-only** Model Context Protocol server to coding agents (Claude Code, Codex, Cursor, custom orchestrators):

| MCP Tool | Returns |
|---|---|
| `yuba_status` | Per-stack mainline SHA, active leases, WIP owner/age, targeted debt, out-of-band state drift. |
| `yuba_provenance(stack, addr)` | Last commit, actor, host, worktree, and timestamp for a specific resource address. |
| `yuba_check_branch(stack, head_sha)` | Structured conflict report: whether applying `head_sha` would revert live work, and who owns it. |
| `yuba_runs(stack, limit)` | Recent redacted run summaries, including partial failures and bypass flags used. |

**Recommended pattern:** *"Agents plan, humans approve."*
- Set `approval: require_tty` and honor `YUBA_ACTOR_KIND=agent` (plan-only) for agent shells.
- **Honest security note:** `yuba mcp` exposes no mutating tools, and CLI approval policies are **advisory** if an agent shares your interactive shell and credentials. For hard enforcement, issue agents a separate read-only SSH principal / credential scope on the runner.

---

## Threat Model

**Assets:** cloud/infrastructure credentials, `.tfstate`, in-flight `plan.bin`, S3 ledger integrity, and runner host integrity.

**Trust boundaries:** `Laptop (human + short-lived creds)` ↔ `SSH (short-lived cert)` ↔ `Runner (unprivileged yuba user -> DynamicUser unit)` ↔ `Cloud / Target APIs + S3`.

**In scope:**
- Accidental stale-branch reverts across multiple laptops, worktrees, CI, and agents.
- Concurrent writers racing on the same stack (fenced S3 CAS leases).
- Accidental destructive applies during rapid iteration (`patch` mode).
- Disconnected laptops mid-apply (detached supervisor + tmpfs output log).
- Idle runner compromise (no long-lived cloud/vault credentials stored on the runner; write credentials exist only between human approval and run exit).

**Out of scope:**
- A malicious operator who already possesses valid runner SSH + cloud apply credentials.
- A compromised runner host with `root` access *during* an active apply (root can inspect live process memory and tmpfs).
- A compromised SSH/OIDC certificate authority or compromised S3 bucket admin.
- Secret scanning bypasses: `gitleaks` on WIP snapshots is **heuristic**, not a formal guarantee.

> **No hype claims:** We intentionally avoid saying "zero credentials at rest" or "zero-trust." During an active remote run, ephemeral credentials live in supervisor memory (`MADV_DONTDUMP`) and `:noswap` tmpfs, and `plan.bin` lives in unit `PrivateTmp` (optionally encrypted via `TF_ENCRYPTION`) until the unit exits. On kernels < 6.4 without `noswap`, configure encrypted swap or zram.

---

## Break-Glass Recovery

*"What if `yuba` or the runner VM is completely gone during an outage?"*

1. **Your state is untouched.** OpenTofu `.tfstate` lives in your own S3 bucket in standard format. Run plain `tofu -chdir=tofu/core apply` directly from any laptop—zero lock-in.
2. **Local fallback is built in.** `yuba apply --local` runs the exact same guards, gates, and S3 ledger directly on your laptop without touching any remote runner.
3. **Resync after break-glass.** Next time you run `yuba status`, the S3 state fingerprint check detects the out-of-band move immediately. Run `yuba ledger repair [stack]` to acknowledge the new state fingerprint and mainline SHA.

---

## Comparison

*Accurate as of December 2026; corrections via PR are welcome.*

| Tool | Server required? | Where creds live | Survives laptop disconnect? | Prevents stale-tree reverts? | Engines | State hosting | Cost / License |
|---|---|---|---|---|---|---|---|
| **`yuba`** | Optional (SSH + systemd) | Per-phase on caller; RAM/tmpfs during run | ✅ (remote runs) | ✅ Mainline ancestry + fenced lease | OpenTofu, NixOS, goose, VyOS | Bring your own (S3) | Apache-2.0 |
| **OpenTofu + S3 lock** | No | Laptop | ❌ | ❌ (mutex only) | OpenTofu | Bring your own | MPL-2.0 |
| **Terramate** | Optional (Cloud) | Laptop or CI | CI only | ❌ (branch/PR workflow) | OpenTofu, Terraform | Bring your own | MPL-2.0 / Commercial |
| **Digger / OpenTaco** | Minimal orchestrator | CI runners | ✅ (CI) | PR-level lock | OpenTofu, Terraform | Bring your own | Apache-2.0 / Commercial |
| **Atlantis** | Yes (web server) | Long-lived on server | ✅ | PR-level lock | OpenTofu, Terraform | Bring your own | Apache-2.0 |
| **HCP Terraform / Spacelift** | Hosted / agents | Platform / workers | ✅ | VCS-driven runs | OpenTofu, Terraform | Hosted or BYO | Commercial |
| **Flux / tofu-controller** | Yes (Kubernetes) | In-cluster workload ID | ✅ | ✅ (`main` wins) | K8s (+ Tofu CRD) | etcd / S3 | Apache-2.0 |
| **Stategraph** | Yes (Postgres) | Orchestrator / caller | ✅ | Subgraph locks (not git-ancestry) | OpenTofu, Terraform | Postgres graph (commercial) | MPL-2.0 / Commercial |
| **`formae`** | Yes (agent) | Long-lived on agent | ✅ | ✅ Live inventory + soft conflict | Native Pkl plugins | None (agent DB) | FSL (source-available) |

---

## Inspirations & Credits

`yuba` stands on the shoulders of several remarkable tools and ideas:

- **[`formae`](https://github.com/platform-engineering-labs/formae) (Platform Engineering Labs)** — the primary operational inspiration for `yuba`: `patch` vs. `reconcile` safety modes, soft conflict rejection with explicit resolution, first-class persisted detachable commands, and MCP-native agent visibility.
- **[`Stategraph`](https://github.com/stategraph)** — for articulating Terraform/OpenTofu concurrency as a distributed-systems problem rather than just a file-locking problem.
- **[`OpenTofu`](https://opentofu.org)** — for native S3 conditional-write locking (`use_lockfile`), `-target-file`, client-side plan/state encryption (`TF_ENCRYPTION`), and keeping open-source HCL thriving.
- **[`Terramate`](https://terramate.io)** & **[`Digger` / `OpenTaco`](https://github.com/diggerhq/opentaco)** — for proving multi-stack orchestration and CI/CD don't require a heavyweight hosted TACO.
- **[`Flux`](https://fluxcd.io)** & **[`Argo CD`](https://argo-cd.readthedocs.io)** — for setting the bar on continuous mainline reconciliation and unambiguous drift semantics.
- **`git-credential` / Docker credential helpers / AWS `credential_process`** — for the timeless, vendor-neutral subprocess credential protocol.
- **[`mise`](https://mise.jdx.dev)**, **[`just`](https://just.systems)**, and **[`jj` (Jujutsu)](https://github.com/jj-vcs/jj)** — for showing what zero-flag-soup, deeply ergonomic developer tooling feels like.

---

## Status & Roadmap

`yuba` **v0.1.0-alpha** is implemented and tested (`go test -race ./...`, pure-Go static builds for `linux/amd64`, `linux/arm64`, and `darwin/arm64`):

- [x] Architecture & security design (v2 protocol, S3 fenced ledger, `yuba-run@.service`, `yuba.yml` JSON Schema)
- [x] Core Go binary: config loader + strict YAML validation + credential helper protocol + `yuba doctor`
- [x] S3 CAS lease (with monotonic fencing tokens) + split ledger (`head.json` + immutable `runs/<id>.json`) + `yuba status`
- [x] OpenTofu adapter (`plan`, `apply` patch gate, `reconcile`, 2-phase `--fast`, `apply -json` partial provenance)
- [x] Auto-WIP snapshots (`refs/yuba/wip/<stack>`), `gitleaks` gate, `yuba resume`, `yuba wip drop`
- [x] Remote runner (`yuba runner ssh` + `yuba runner supervise` + `yuba-run@.service` + NixOS module + `yuba runs`)
- [x] NixOS preview against the running host
- [x] NixOS apply, opt-in per stack (test activation with a rollback watchdog on the host)
- [x] Read-only `yuba mcp` server
- [x] End-to-end integration test suite (ancestry guard, auto-WIP, patch/reconcile gate, out-of-band state drift, phase-split runner)
- [x] Per-run `TF_ENCRYPTION` plan-file encryption & `yuba-cache-fill` mirror helper unit

---

## Security & License

- See [SECURITY.md](SECURITY.md) for vulnerability reporting and supported versions.
- Licensed under the [Apache License, Version 2.0](LICENSE).

## Execution safety and history

Local and SSH mutations pin the ledger versions of the selected stack and its dependencies. Yuba validates those versions after acquiring the lease and again before writing an apply intent. A lost lease cancels execution. Approval expiry and cancellation release the lease and remove temporary plans. OpenTofu waits up to 30 seconds for its own state lock. Yuba never force-unlocks it. Remote mutations require a runner advertising fenced execution support.

A successful head update carries a pending copy of the redacted run record. The next guarded execution can finish an interrupted audit write, including an already written identical record. An unresolved apply intent blocks further mutation. Inspect the runner and the real state before explicitly repairing a ledger. A repair of an interrupted intent leaves verification due. It moves the intent's receipts into an immutable run record with outcome `unknown`, shown by `yuba runs list <stack>`. If the write stops halfway, repeating the repair or the next guarded run finishes it.

A cancelled run closes itself only when the host was observed back on its previous system. Every other cancelled apply keeps its intent until `yuba ledger repair`, because Yuba cannot tell what a person would have to check: an OpenTofu process may have been killed before saving state, a database or router command may have landed without a reply, a degraded rollback has failed units, and a completed change never ran its `post_apply` hooks.

New goose migrations wait while the checkout differs from the applied revision of their NixOS stack in a file that stack watches, even when only the goose stack is named. A goose plan without migrations still verifies the database. A NixOS stack without `watch` or `dir` has no files to compare, so declare them. The client that started the run makes this comparison. `yuba runs approve` does not repeat it, because the approving checkout may be at another revision and the runner does not report the one it planned. The runner still requires the verified host.

Use `yuba runs history` for the last 20 mutating invocations and `yuba runs history <invocation-id>` for one. Invocation IDs match telemetry trace IDs. Summaries live under `_invocations/runs/` and record the client's final observation. A disconnect can leave a remote result unknown. Check `yuba runs show <run-id>` and `yuba runs list <stack>` for the authoritative result. A client that exits abruptly may leave no final summary.

Use `yuba plan --changed` to inspect outstanding work. A subsequent approved `yuba apply --changed` selects again in dependency order and always plans afresh. No approvals or saved plans are replayed. Targeted debt clears after an untargeted, fully refreshed clean mainline no-op with verifiable OpenTofu inputs or an explicit full reconcile. Stack equivalence uses tracked entries in the stack directory, watch patterns and Yuba configuration. Declare shared inputs in watch patterns. External input repositories disable digest-based clearance.
