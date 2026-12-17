# Architecture

Scraperack runs short-lived workloads in Firecracker microVMs across a cluster of Linux
machines. The core knows nothing about what runs inside the VMs: it schedules microVMs and
moves opaque payloads to them. Plugins give the payloads a meaning.

```text
               ┌───────────────────────────── controller host ─────────────────────────────┐
  clients ───▶ │  controller :7070 (API key)  ──  SQLite (cluster state, tasks)             │
  GUI :8080 ─▶ │  controller 127.0.0.1:7071 (admin, no key)                                 │
               │      │   └── plugins (supervised processes, one Unix socket each)          │
               └──────┼────────────────────────────────────────────────────────────────────┘
                      │ HTTP (node credential)
          ┌───────────┴────────────┐
     ┌────▼─────┐             ┌────▼─────┐
     │  node    │   ...       │  node    │   pulls work, images, disks; reports VMs
     │ ┌──────┐ │             │ ┌──────┐ │
     │ │ VM   │ │ vsock :5000 │ │ VM   │ │   /sbin/scraperack-init (guest agent, PID 1)
     │ │ exec │ │             │ │ exec │ │   └── pool executor (optional)
     │ └──────┘ │             │ └──────┘ │
     └──────────┘             └──────────┘
```

## Pieces

**Controller** (`scraperack controller`) holds cluster state: images, pools, disks, nodes,
plugins, and tasks. It schedules tasks onto nodes, serves the API on port 7070 (API keys
required, see [API](api.md#authentication)) and on a private admin address, distributes
images and disks, and supervises plugins. State lives in
`/var/lib/scraperack-controller/scraperack.db`.

**Node** (`scraperack node`) runs on every worker machine. A single-machine install also
runs it on the controller; a control-plane-only install does not. It downloads images and
disks, keeps one snapshot per pool, keeps warm microVMs ready, long-polls the controller
for work, runs it, and reports the result with CPU and memory metrics. Each VM runs in its
own cgroup v2 with CPU, memory, and PID limits.

**Guest agent** (`/sbin/scraperack-init`) is injected into every imported image and runs as
PID 1. It mounts the pool's extra disks, starts the pool's executor or the image's own
entrypoint, configures networking, and relays each task payload to the executor over a
Unix socket. See [Executors](executors.md).

**GUI** (`platform/gui`, port 8080) is a NiceGUI console over the controller's admin address,
so it needs no API key. It has no login yet: keep it on a trusted network. Plugins add their
own pages to its sidebar, and API keys are managed there.

**Plugins** are separate programs, in any language, that add a workload type: they create
pools, upload disks, ship an executor, and give tasks a meaning. The Python plugin turns
pools into Python environments and tasks into executions. See
[scraperack-plugins](https://github.com/damadjan/scraperack-plugins/tree/main/docs).

## A task, end to end

1. A client (usually a plugin SDK) sends `POST /v1/tasks` with a pool name and payload.
2. The controller stores it, then assigns it to an online, non-draining node that has the
   pool's image and disks (see [Scheduling](#scheduling-and-capacity)). If the pool is at
   `max_instances` the task waits in the queue, or is rejected with `queue: false`.
3. The node takes an idle VM, or restores one from the pool snapshot in a few hundred
   milliseconds, and sends the payload over vsock to the guest agent.
4. The guest agent passes it to the executor and returns its reply.
5. The node reports result, stdout, stderr, error, and metrics. The VM goes back to the idle
   set (`reuse`) or is destroyed.
6. The client reads the result with `/v1/tasks/{id}/wait` and `/result`.

## Scheduling and capacity

Each node advertises CPU (millicores) and memory (MiB). A pool's VM must fit on a node, but
the sum of VMs is not capped: overcommit is managed by the pool owner through
`max_instances`. Idle VMs count against their node until they expire.

The scheduler packs work into as few nodes as possible. Among the nodes that can run the
pool it picks, in order:

1. a node where the VM fits in free memory (or that has an idle VM of the pool),
2. in the provider with the lowest priority,
3. with an idle VM of the pool,
4. with the least free memory, so the other nodes empty out.

When no node has room, the least overcommitted node in the lowest-priority provider takes the
task. Warm VMs are kept in the lowest-priority provider that can run the pool.

**Providers.** Every node is in one provider, set when it starts (`--provider`, `SCRAPERACK_NODE_PROVIDER`,
default `on-prem`). `PUT /v1/providers/{name} {"priority": 10}` makes a provider overflow capacity:
its nodes get work only when the providers with lower priority are full.

**Mirrors.** Nodes download images and disks from the controller. A provider far from it, or
behind a slow uplink, can use a mirror instead: a Scaleway Object Storage bucket (One Zone) that
holds a copy of every image and disk. The controller creates the bucket, uploads what is
missing (artifacts the busiest pools need first), deletes what is gone, and checks the bucket
again every minute and whenever an image or disk is added. `PUT /v1/providers/{name}
{"priority": 100, "mirror": "scraperack-waw"}` points a provider at a mirror. Its nodes then get
a six-hour signed link per artifact and download it straight from the bucket; they hold no key
and verify every file's SHA-256 as usual. An artifact the mirror doesn't hold yet waits there
until it is uploaded; nodes of that provider never fall back to the controller. Objects are
named by content (`images/<sha256>`, `disks/<sha256>`). An interrupted upload starts over. The
secret key is stored encrypted with the controller's secret key and never shown again.

**Draining.** `PATCH /v1/nodes/{id} {"draining": true}` stops new tasks and warm VMs on a
node; idle VMs stop and running tasks finish. `GET /v1/nodes` shows `drained: true` once
nothing runs, and the node can then be deleted. `{"draining": false}` takes work again.

**Lost nodes.** A node that has not reported for 15 s gets no tasks, and tasks assigned to
it but not yet picked up queue again. After 60 s its running tasks fail (volume tasks queue
again and wait for their volume's node). The controller also ends any running task 60 s
after its pool's timeout, in case its node never reports it.

**Images and disks.** A node fetches only the images and disks of the pools it can run,
those with queued tasks first, and runs a pool's tasks as soon as it holds that pool's
artifacts. It is `ready` once it holds all of them, `syncing` until then. Downloads and
snapshot builds run beside the heartbeat and task pickup, so they never delay either.

Tasks with a [volume](volumes.md) are the exception: they run where their volume is, and
when that node's reserved memory would exceed its total, the volume first moves to a node
with room.

## Snapshots and pool revisions

A node boots each pool's VM once, lets the guest agent mount disks, start the executor and
hand it the pool's preload, then snapshots it. Every later VM of that pool is restored from the
snapshot. Changing a VM-affecting pool setting (image, CPU, memory, disk size, disks,
executor, network, ports, preload, reuse, volume mount) bumps the pool's `revision`: idle VMs are replaced and running ones finish
first.

Restores are fast because the guest does not fault its memory in page by page. Firecracker
hands the guest memory to the node over userfaultfd; the first restore of each snapshot
records which pages it touches in its first 15 seconds (`working-set.json` next to the
snapshot), and later restores copy exactly those pages in before the VM resumes. While the
VM runs, the node fills in the rest of its memory in 2 MiB chunks, so the guest stops
paying a handler round trip for every new page within seconds (each one is slow with nested
virtualization). Chunks that are all zeros, most of a snapshot's memory, are mapped to the
zero page instead of copied. Pools with `huge_pages` use 2 MiB guest pages: faults, the
working set and the fill then work in whole 2 MiB pages, and zero chunks are copied from a
zeroed buffer since huge pages have no shared zero page. The restored guest then gets its clock, network and preload in one request. Set
`SCRAPERACK_NODE_PREFAULT=0` in `/etc/scraperack/node.env` to map the memory file instead.
