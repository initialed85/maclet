# maclet architecture

maclet is a Darwin node agent for an existing Kubernetes/K3s cluster. It lets
an Intel or Apple Silicon Mac participate in scheduling, networking, workload status,
logs, and exec without pretending that a native macOS process is an isolated
Linux container.

The repository currently builds one `maclet` executable. The root `main.go` is
only a process-exit wrapper; the implementation is in `pkg/maclet`, and the
small Kubernetes HTTP transport and upstream API type aliases are in `pkg/kube`.
maclet intentionally uses a narrow Kubernetes API client instead of
`client-go`.

## Runtime topology

```mermaid
flowchart LR
    subgraph Cluster["Existing Linux K3s cluster"]
        API["K3s API servers<br/>Kubernetes API + supervisor"]
        CoreDNS["CoreDNS<br/>kube-dns Service<br/>10.43.0.10"]
        Flannel["Linux Flannel<br/>VXLAN VNI 1 / UDP 8472"]
        LinuxPods["Linux Pods and Services<br/>10.42.0.0/16 + 10.43.0.0/16"]
        API --> CoreDNS
        Flannel <--> LinuxPods
    end

    subgraph Mac["macOS Darwin node"]
        CLI["maclet executable<br/>root main.go wrapper"]
        Agent["pkg/maclet<br/>join + reconciliation"]
        NodeAPI["Node API client<br/>K3s-issued client cert"]
        ControllerAPI["Controller API client<br/>K3s-issued controller cert"]
        PeerAPI["Optional peer API client<br/>explicit kubeconfig"]
        VXLAN["darwin-vxlan child<br/>privileged via sudo -n"]
        Bridge["isolated vmnet bridge<br/>PodCIDR address + aliases"]
        Resolver["/etc/resolver/cluster.local<br/>managed by resolver-helper"]
        Workloads["workload manager<br/>Pod -> Macker mapping"]
        Macker["Macker<br/>trusted native runtime"]
        Native["native Darwin process<br/>no Linux namespace"]
        Kubelet["HTTPS kubelet endpoint<br/>:10250 + mTLS"]
        Journal["~/.maclet<br/>certificates + state + journal"]
        Tunnel["K3s remotedialer<br/>/v1-k3s/connect"]
    end

    CLI --> Agent
    Agent --> NodeAPI
    Agent --> ControllerAPI
    Agent -. optional override .-> PeerAPI
    NodeAPI <--> API
    ControllerAPI <--> API
    PeerAPI <--> API

    Agent --> VXLAN --> Bridge
    Bridge <--> Flannel
    Bridge <--> LinuxPods

    NodeAPI -->|read kube-dns ClusterIP| Resolver
    Resolver -->|native macOS DNS queries| CoreDNS

    Agent --> Workloads --> Macker --> Native
    Native <--> Bridge
    Agent --> Kubelet
    Workloads --> Kubelet
    Kubelet -->|logs and exec| Macker

    Agent <--> Tunnel <--> API
    API -->|proxy logs/exec| Tunnel
    Agent --> Journal
    Workloads --> Journal
```

## Components

### `maclet`

The command-line entry point and node daemon. A long-running `join` performs
these responsibilities:

- bootstraps K3s credentials and persists them under `~/.maclet`;
- creates or reconciles the Darwin `Node` and its `kube-node-lease` Lease;
- waits for the assigned PodCIDR;
- starts and supervises `darwin-vxlan`;
- publishes Flannel node annotations;
- configures the macOS cluster DNS resolver;
- reconciles opted-in Pods through Macker;
- serves the kubelet logs/exec endpoint; and
- drains workloads and cleans up owned state during graceful shutdown.

The daemon runs as the invoking user whenever passwordless `sudo -n` is
available. On a new state directory, its default Node name is derived from the
local macOS hostname and normalized to a Kubernetes-compatible DNS name. An
explicit `--node-name` overrides that value; when existing state is reused,
the persisted Node name is retained and an explicit name must match it. Only
operations that need host privileges are elevated:

- `darwin-vxlan` startup;
- route, ARP, and address operations; and
- the resolver helper that writes `/etc/resolver/cluster.local`.

A join takes a nonblocking advisory lock at `~/.maclet/daemon.lock` (or the
configured state directory), preventing two local supervisors from racing one
Node, network, or native workload runtime. The lock applies to `join`; the
existing destructive `leave` command remains a separate operator action.

Normal joins run under an outer retry supervisor with capped, deterministic
backoff. A session that remains established for at least 30 seconds resets the
retry attempt counter before a later reacquisition. Jitter is intentionally
omitted until retry behavior is operationally validated. Once local runtime is
established, transient API failures retain workloads, aliases/routes, VXLAN,
and kubelet HTTPS while status, Lease, Pod-list, DNS, and peer reconciliation
retry on later heartbeats. Status and Lease renewal run on their own five-second
clock with a round deadline, because the cluster's node monitor grace period is
what turns a delayed heartbeat into `NotReady` and eviction. `--once` bypasses the
outer supervisor and remains a single strict pass.

### `darwin-vxlan`

The separate Rust process provides the Flannel-compatible L2 transport over
macOS vmnet. maclet supplies:

- VNI `1`;
- UDP port `8472`;
- MTU `1450`;
- the Mac underlay address;
- the assigned Darwin PodCIDR bridge address; and
- repeated PodCIDR-to-underlay peer mappings.

The Mac-side bridge name is discovered from vmnet and remains an implementation
detail. It is not derived from the PodCIDR.

The tunnel sends known unicast frames to the peer selected by destination
CIDR/MAC and fans out only broadcast, multicast, unknown, or otherwise
unmapped traffic. maclet creates one synthetic gateway and ARP entry per Linux
peer. The Service CIDR and unknown fallback use the configured
`--vxlan-remote` peer.

### `macker`

Macker is the trusted native workload runtime. maclet launches it with an
external network configuration:

- a direct PodCIDR address alias on the VXLAN bridge;
- the bridge interface and gateway metadata;
- image environment and Kubernetes container configuration;
- optional hostPath-backed mounts; and
- published ports, which use per-workload Macker node ports and PF redirects
  by default; and
- lazy image pulls through Macker when a scheduled Darwin image is absent from
  the local store.

Macker starts ordinary macOS processes. It does not provide a Linux namespace,
filesystem, capability, or security boundary.

### Kubernetes API clients

maclet maintains two K3s-issued API identities:

1. **Node client** — the client-kubelet certificate for the registered
   `system:node:<name>` identity. It handles Node/Lease heartbeats, the assigned
   Pod list, scoped Pod status updates, kubelet bootstrap material, and the
   cluster DNS Service lookup.
2. **Controller client** — the `system:k3s-controller` certificate obtained
   from the K3s agent endpoint with the join token. Maclet uses it to list peer
   Nodes and read their Flannel annotations, just as the normal K3s agent's
   Flannel process does.

An explicitly configured peer kubeconfig remains an override for unusual RBAC
layouts and is used for operations that need delete permission, such as stale
native-Pod cleanup and `leave`. Neither K3s-issued identity is granted broad
Pod-delete permission.

## Join and bootstrap sequence

1. Read a K3s token from `--token`, `--token-file`, or stdin.
2. Choose the explicit `--node-name`, the persisted state name, or a
   Kubernetes-compatible form of the local hostname.
3. Fetch `/cacerts` and validate the token's CA hash.
4. Authenticate to K3s agent endpoints using HTTP Basic auth as user `node`.
5. Retrieve `/v1-k3s/config` and decode the cluster Pod/Service CIDRs and
   preferred `ClusterDNSs`/`ClusterDNS` values; persist them for restarts.
6. Generate or reuse the persisted per-node password and client key material.
7. Request K3s client-kubelet and `system:k3s-controller` certificates and
   persist the resulting state.
8. Create or reconcile the Darwin Node for the host architecture (`arm64` or
   `amd64`) and retain its assigned PodCIDR.
   State persists a random instance ID and the Kubernetes Node UID; the Node
   carries the instance ID in `k8s-darwin.dev/maclet-instance-id`. A different
   marker or persisted UID is a hard name conflict. A pre-existing unmarked but
   compatible Node requires one explicit `--adopt`; create conflicts are read
   back and verified rather than overwritten or deleted.
9. Recover matching orphaned darwin-vxlan processes and stale bridge/Pod-IP
   aliases from an earlier unclean exit, then start the VXLAN transport, install
   Darwin routes/ARP state, and publish Flannel annotations.
10. Discover the `kube-dns` Service with the node client, falling back to the
    configured ClusterDNS values when necessary, and install the macOS resolver
    file when resolver integration is enabled.
11. Start the kubelet HTTPS endpoint and one remotedialer tunnel per discovered
    K3s API server.
12. Begin the five-second Node status/Lease renewal loop and the ten-second
    Pod/network reconciliation loop, and hold the macOS idle and system-sleep
    power assertions until the session ends.

A subsequent join must reuse the original state directory. K3s stores only a
hash of the node password, so deleting local state without deleting the
corresponding Node and node-password Secret prevents rejoining the same name.
The persisted instance ID and Node UID prevent a different local state
directory from silently taking over that cluster-global Node name. If an
owned Node is deleted, a later join may recreate it; a concurrent create is
always fetched and ownership-checked before any metadata convergence.

## Networking model

For an assigned Darwin PodCIDR such as `10.42.8.0/24`, maclet reserves:

- `10.42.8.0` — network address;
- `10.42.8.1` — VXLAN bridge address; and
- `10.42.8.2` and other peer-specific synthetic gateways.

Native workload aliases start at the next available address, normally
`10.42.8.3`. These aliases are host-level addresses on the shared Darwin
network stack. They are not network namespaces or independently isolated
interfaces.

The Linux peers learn the Darwin PodCIDR and VTEP through the Flannel
annotations published on the Node. maclet learns Linux peer PodCIDRs,
underlay addresses, and VTEP MACs from the peer API client and passes those
mappings to darwin-vxlan. Multi-peer routing is destination-specific; it is not
blind frame replication.

The Service CIDR route allows native workloads and the Mac itself to reach
ClusterIP Services, including CoreDNS. It is obtained from K3s agent
configuration by default, with the explicit `--service-cidr` override retained.
Traffic still traverses the Linux
Flannel/kube-proxy path according to the selected fallback peer.

## DNS model

maclet does not mirror CoreDNS records into `/etc/hosts`, and it does not watch
the CoreDNS ConfigMap for live records. The ConfigMap contains the Corefile
and static `NodeHosts` data. CoreDNS's Kubernetes plugin watches Services,
EndpointSlices, and other Kubernetes resources itself.

Instead, maclet discovers the `kube-dns` Service ClusterIP and writes:

```text
/etc/resolver/cluster.local
```

macOS's native resolver then sends `cluster.local` queries to the real CoreDNS
Service. This preserves CoreDNS behavior such as headless Services, SRV
records, TTLs, and endpoint changes. The resolver file is atomically managed by
a small `resolver-helper` subcommand invoked through `sudo -n`; unmanaged files
are never overwritten. Startup and heartbeat reconciliation detect a changed
or manually removed managed file.

macOS does not receive each Kubernetes Pod's namespace-specific `resolv.conf`
search list. Native workloads should therefore use fully qualified names such
as `service.namespace.svc.cluster.local` when they need deterministic service
resolution.

The search list is a separate, best-effort mechanism. maclet writes
`svc.cluster.local` and `cluster.local` onto the network service that owns the
underlay address with `networksetup -setsearchdomains`, then reads
`scutil --dns` to confirm the domains are live. A service already carrying foreign
search domains is left alone, foreign domains that appear later are handed back,
and a live-resolver mismatch is reported rather than contested. The mismatch is
worth reading: a device can have several network services and only the one macOS
treats as primary feeds `State:/Network/Global/DNS`, so writing to an inactive
service is accepted and ignored. macOS also applies search suffixes only to names
without a dot, and CoreDNS holds no `<service>.svc.cluster.local` record, so a
bare Service name needs a namespace suffix such as `woodpecker.svc.cluster.local`,
published with `--dns-search-domain`, while two-label and fully qualified names
bypass the search list entirely.
The applied service and list are recorded in `<state-dir>/search-domains.json` so
`maclet leave` reverses the join's change. Search domains cannot be scoped per
Pod: macOS stores them per network service.

## Workload reconciliation

Only Pods carrying the native workload label and assigned to the Mac are
eligible. The initial runtime deliberately supports one container per Pod. HostPath
volumes use Macker's trusted live symlink mappings; ConfigMap volumes are
materialized under the state directory per Pod and volume name, then exposed
through the same mapping. Generic `nfs.csi.k8s.io` PVCs resolve their Bound PV,
mount the validated server/share beneath a journaled per-Pod path through the
sudo-owned helper, and pass the mount (plus contained subPath) through the
same mapping. NFS mounts are host-visible and Macker cannot enforce read-only
semantics on the symlink mapping; lifecycle ownership is journaled so restart
cleanup only unmounts paths maclet owns. The materialized files are writable copies
unless the runtime can enforce read-only volumes. maclet asks in order of evidence:
`macker volumes --probe --format json` (Macker ≥ `f61c2bb`) attempts a real temporary
read-only mount and a write inside it and answers with `probe_status`, the only verdict
that cannot be produced by a helper merely being present; `macker volumes --format json`
(`read_only_supported`) gives the runtime's unproven verdict and is used where the probe
does not exist or reported `mount_not_attempted_privilege`, which says nothing about the
kernel; and where the installed Macker cannot answer at all, maclet falls back to the
`HOST:CONTAINER[:ro]` usage marker (contract/version) plus its own look for a nullfs mount
route (a helper, or a `null.fs` mount bundle; the `vfs.generic.nullfs` oid is read for
wording only and never grants, because `vfs.generic` lists tunables rather than filesystems
and registration is not mountability). Where Macker does answer, the mount route is read
from what it publishes -- `helpers`, `search_paths`, `nullfs_bundles`, `nullfs_bundle_found`
and `nullfs_bundle_path`, all five present in build-41 (`7837864`) -- with the helper names
narrowed to `mount_null*` so a generic `/sbin/mount` is never read as a nullfs capability,
and with an unproven yes vetoed only when the routes that build named as found are absent
from the node. Macker's
`reason` is carried verbatim into the Pod's refusal; its `guidance` field is a
node-operator checklist, so maclet logs it and keeps it out of the Pod's status. Macker
then enforces a node-wide read-only nullfs mount for the volume's lifetime (privileged,
like PF and NFS). The fallbacks matter because the marker is argument grammar, not a
kernel measurement: on macOS 26 /
Darwin 25.6 arm64 `nullfs` is registered but xnu's `nullfs_mount()` refuses every
task without the private entitlement `com.apple.private.nullfs_allow`, with no
superuser fallback, so `readOnly` hostPath mounts are refused
at admission rather than launched into a mount failure, and enforced read-only
comes from a `readOnly` PersistentVolumeClaim mounted host-side with
`mount_nfs -o ro`. Read-only is a
write restriction on that mount point, not containment: the workload is a plain
process without `chroot` and can reach the host path directly. A `readOnly`
mount whose resolved host path is a single file is refused at reconciliation,
because macOS cannot nullfs a single file, as is a `readOnly` request against a
Macker or node that cannot enforce `:ro` — maclet never runs such a mount writable,
and it learns from a Macker mount failure to stop forwarding `:ro` until the
installed Macker binary changes. Where Macker's `volumes` report answered the
capability question, its own `reason` text is carried into the refusal, so the Pod
status and Event state the measured cause ("this macOS has no null filesystem bundle
at /Library/Filesystems/null.fs") rather than a generic claim that verification
failed; Macker minimums for the fallback wording are `363dc0c` (mount lifecycle) and
`4527b97` (capability probe).
`KUBERNETES-PARITY.md` states the node's contract for every core Pod field,
including the deviations that fail closed and the ones that are simply absent on
a trusted-native node. Every reconciliation pass:

1. lists Pods assigned to the registered Node;
2. handles deletion and terminal lifecycle state;
3. allocates or validates a PodCIDR address alias for ordinary Pods; hostNetwork
   Pods use Macker host networking and the node IP instead;
4. resolves supported ConfigMap/Secret environment sources and downward-API
   field references through the authorized peer client, then validates
   supported volumes, environment, ports, and image configuration;
5. constructs a reproducible Macker invocation, redacting environment values
   in debug output;
6. launches a detached Macker workload and verifies its inspected lifecycle
   state rather than trusting the launcher alone;
7. persists ownership before considering the workload healthy; and
8. updates Pod phase, conditions, container state, PodIP, HostIP, restart count,
   and exit metadata. HostNetwork Pods require `ClusterFirstWithHostNet` and
   report the node IP as both PodIP and HostIP. Alongside a status it authored,
   maclet files a legacy `core/v1` Event carrying the same named reason, the
   detail, and a pointer into `KUBERNETES-PARITY.md`, so `kubectl describe pod`
   reports the node's own account instead of only the scheduler's. Events are
   keyed to the state they describe and written once, with `count` raised if that
   state is still true 30 minutes later; the count is maclet's own tally merged in
   with a patch, because NodeRestriction lets a node create and patch Events but not
   read them back. An Event name always keeps the hash that distinguishes two states
   of one Pod -- when the name will not fit in 63 characters it is the readable part
   that is cut, otherwise two reports would collide on one object and one line would
   be lost. An ordinary running Pod is not narrated. Filing an Event cannot fail the
   reconciliation pass it follows, and a failed write is retried on the next pass
   rather than remembered as already said.

The ownership journal allows startup reconciliation to remove orphaned Macker
containers and IP aliases after a daemon crash. Before stopping/removing a
Macker container, maclet archives up to 1 MiB of its logs into a state-owned
retention file. Retained records remain addressable by namespace, Pod UID, and
container across restart and are served by the kubelet logs handler after
Macker cleanup; a configurable 24-hour TTL prunes records and files.
ConfigMap, Secret, PVC, and PV lookups require an explicitly configured,
authorized peer API identity. The token-backed `system:k3s-controller`
identity is intentionally not assumed to read namespace storage/configuration
objects, and the restricted `system:node` identity is not broadened. Missing
peer credentials or API 403s remain Pending with actionable
`--peer-kubeconfig` guidance. A separate cleanup controller can
force-delete old terminating native Pod objects using a narrowly scoped cluster
identity; maclet itself does not broaden the node identity with general
Pod-delete permission.

## Kubelet streaming

When VXLAN and Macker are enabled, maclet serves HTTPS on the advertised Node
IP and port `10250` using a K3s-issued serving certificate and client CA.
K3s API servers reach this endpoint through reconnecting
`/v1-k3s/connect` remotedialer sessions. The server supports:

- `kubectl logs` through Macker's detached log capture; and
- Kubernetes SPDY remotecommand exec, including stdin/stdout and v4 exit status
  propagation, translated into `macker exec` operations.

This is protocol compatibility, not a security boundary. Commands execute as
native child processes with the workload's host-level filesystem and network
access.

## Resource metrics

The same HTTPS endpoint serves `/metrics/resource` for the cluster's
metrics-server. The endpoint accepts the metrics-server's bearer-authenticated
scrape and emits the kubelet resource metric families used by `kubectl top`.
Node CPU time and working-set memory are derived from macOS host statistics;
managed native Pods use the Macker launcher/process tree's CPU time and
resident memory. The Node status advertises host CPU and memory capacity so
`kubectl top nodes` can calculate percentages. Metrics are intentionally
best-effort process statistics, not cgroup-enforced container accounting.

## Shutdown and cleanup

On `SIGINT` or `SIGTERM`, maclet:

1. marks and cordons the Node using its ownership annotation;
2. stops and removes native Macker workloads;
3. removes PodCIDR aliases, routes, and ARP entries;
4. clears published Flannel annotations;
5. removes the managed `/etc/resolver/cluster.local` file; and
6. stops the darwin-vxlan child and vmnet bridge.

The daemon preserves an operator-owned cordon. An unclean kill can leave
transient host state behind, so the next startup reconciles the workload
journal and resolver file, while the network state may require the existing
Darwin networking cleanup path.

After the daemon has stopped, `maclet leave` uses the persisted state and a
separately authorized peer kubeconfig to clear Flannel annotations and remove
the Node, `kube-node-lease` Lease, and K3s node-password Secret. It then removes
maclet's generated local credential and journal files. The command is
idempotent for already-absent API objects but intentionally does not delete
Kubernetes Pods; stale Pod objects remain the responsibility of the scoped
cleanup controller.

## Deliberate boundaries

maclet currently does not provide:

- Linux-style container isolation;
- a native Darwin CNI implementation;
- sidecars or multi-container Pods;
- projected/configMap/Secret volume projection;
- general Kubernetes Service proxying or network policy; or
- the complete kubelet/CRI API surface.

The architecture is intentionally incremental: prove useful scheduling,
networking, DNS, lifecycle, logs, and exec for trusted native workloads first;
then decide whether stronger isolation, broader Kubernetes semantics, or a
single-supervisor distribution is worth the additional complexity.
