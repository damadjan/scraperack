use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr},
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Image {
    pub id: Uuid,
    pub name: String,
    pub sha256: String,
    pub size: u64,
    #[serde(default = "default_compatible")]
    pub compatible: bool,
    #[serde(default = "default_executor")]
    pub executor: Option<String>,
    #[serde(default = "default_image_kind")]
    pub kind: ImageKind,
    #[serde(default)]
    pub docker_source: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ImageKind {
    MicroVm,
    Runtime,
}

fn default_image_kind() -> ImageKind {
    ImageKind::Runtime
}

fn default_compatible() -> bool {
    true
}

fn default_executor() -> Option<String> {
    Some("Python 3.10.11".into())
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Pool {
    pub name: String,
    pub image: Uuid,
    #[serde(default)]
    pub warm_instances: u32,
    pub max_instances: Option<u32>,
    pub cpu_millis: u32,
    pub memory_mib: u32,
    pub disk_mib: u32,
    pub timeout_secs: u64,
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout_secs: u64,
    #[serde(default = "default_reuse")]
    pub reuse: bool,
    #[serde(default)]
    pub network: bool,
    #[serde(default)]
    pub ports: Vec<PortSpec>,
    #[serde(default)]
    pub managed_by: Option<String>,
    #[serde(default)]
    pub preload: Vec<String>,
    /// Bumped whenever VM-affecting settings change; stale VMs are recycled.
    #[serde(default)]
    pub revision: u64,
    /// Extra read-only disks attached after the root filesystem, in order.
    #[serde(default)]
    pub disks: Vec<PoolDisk>,
    /// Command the guest agent starts to handle task payloads.
    #[serde(default)]
    pub executor: Vec<String>,
    /// Extra names that resolve to this pool when submitting tasks.
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub display_name: Option<String>,
    /// Where a task's volume is mounted in the guest. Pools with a mount get a
    /// volume drive in their snapshot; a task that names a volume attaches it there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume_mount: Option<String>,
    /// Back guest memory with 2 MiB huge pages. Faster for memory-hungry guests (browsers)
    /// under nested virtualization, where every new 4 KiB page costs a slow fault.
    #[serde(default)]
    pub huge_pages: bool,
}

impl Pool {
    pub fn disks_ready(&self, node: &Node) -> bool {
        self.disks.iter().all(|disk| node.disks.contains(&disk.key))
    }

    pub fn matches(&self, key: &str) -> bool {
        self.name == key || self.aliases.iter().any(|alias| alias == key)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PoolDisk {
    pub key: String,
    pub mount: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Disk {
    pub key: String,
    pub sha256: String,
    pub size: u64,
    #[serde(default)]
    pub owner: Option<String>,
}

/// A persistent, writable disk that lives on one node and follows its tasks there.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Volume {
    pub name: String,
    pub size_mib: u32,
    #[serde(default)]
    pub owner: Option<String>,
    /// Node that holds the volume's files; set when a task first uses it.
    #[serde(default)]
    pub node: Option<Uuid>,
    /// A suspended microVM's memory and device state is saved with the volume.
    #[serde(default)]
    pub suspended: bool,
    #[serde(default)]
    pub migration: Option<VolumeMigration>,
    #[serde(default)]
    pub migration_failed_at_ms: Option<u64>,
    #[serde(default)]
    pub migration_error: Option<String>,
    pub created_at_ms: u64,
}

/// The volume's files are being copied from one node to another.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VolumeMigration {
    pub from: Uuid,
    pub to: Uuid,
    pub started_at_ms: u64,
}

/// A node that has not reported for this long is offline.
pub const NODE_ONLINE_MS: u64 = 15_000;
/// Running tasks of a node that has not reported for this long fail (volume tasks queue again).
pub const NODE_LOST_MS: u64 = 60_000;
/// The controller ends a running task this long after its pool's timeout, in case its
/// node never reports the timeout itself.
pub const TASK_TIMEOUT_GRACE_MS: u64 = 60_000;
/// Provider of nodes that start without one.
pub const DEFAULT_PROVIDER: &str = "on-prem";
/// A migration that takes longer than this is abandoned.
pub const MIGRATION_TIMEOUT_MS: u64 = 60 * 60 * 1000;
/// After a failed migration, tasks start on the volume's node for this long.
pub const MIGRATION_RETRY_MS: u64 = 5 * 60 * 1000;

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginRecord {
    pub name: String,
    pub version: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub previous_version: Option<String>,
    pub enabled: bool,
    #[serde(default)]
    pub gui: bool,
    #[serde(default)]
    pub icon: Option<String>,
    #[serde(default)]
    pub guest_disk: Option<String>,
    /// Guest disk of `previous_version`, kept so a rollback can use it.
    #[serde(default)]
    pub previous_guest_disk: Option<String>,
    /// Content digest of the guest folder `guest_disk` was built from; an
    /// update with the same files reuses the disk so microVMs keep running.
    #[serde(default)]
    pub guest_digest: Option<String>,
    #[serde(default)]
    pub previous_guest_digest: Option<String>,
    pub installed_at_ms: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub enum PortProtocol {
    Tcp,
    Udp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortSpec {
    pub name: String,
    pub guest_port: u16,
    pub host_port: Option<u16>,
    #[serde(default = "default_protocol")]
    pub protocol: PortProtocol,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishedPort {
    pub name: String,
    pub guest_port: u16,
    pub host_port: u16,
    pub protocol: PortProtocol,
}

fn default_protocol() -> PortProtocol {
    PortProtocol::Tcp
}

fn default_idle_timeout() -> u64 {
    30
}

fn default_reuse() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    Syncing,
    Ready,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VmStatus {
    Idle,
    Running,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MicroVm {
    pub id: Uuid,
    pub pool: String,
    pub status: VmStatus,
    pub task: Option<Uuid>,
    pub pid: Option<u32>,
    pub cpu_millis: u32,
    pub memory_mib: u32,
    #[serde(default)]
    pub guest_ip: Option<Ipv4Addr>,
    #[serde(default)]
    pub ports: Vec<PublishedPort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostMemory {
    pub total_kib: u64,
    pub available_kib: u64,
}

/// Host CPU and disk usage a node measures for the homepage.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HostUsage {
    /// Busy share of all host CPUs since the previous heartbeat, in permille.
    #[serde(default)]
    pub cpu_busy_permille: Option<u16>,
    /// Size and free space of the filesystem that holds the node's data directory.
    #[serde(default)]
    pub disk_total_bytes: Option<u64>,
    #[serde(default)]
    pub disk_available_bytes: Option<u64>,
}

fn default_provider() -> String {
    DEFAULT_PROVIDER.into()
}

/// Settings shared by all nodes of a provider.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Provider {
    /// Providers with a lower priority get tasks and warm microVMs first.
    #[serde(default)]
    pub priority: i32,
    /// Mirror the provider's nodes download images and disks from, instead of the controller.
    #[serde(default)]
    pub mirror: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MirrorKind {
    /// A bucket of Scaleway Object Storage (One Zone).
    Scaleway,
}

/// A copy of every image and disk, kept in sync, that nodes download from.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Mirror {
    pub id: Uuid,
    pub kind: MirrorKind,
    /// Where the bucket is, such as `pl-waw`.
    pub region: String,
    pub access_key: String,
    /// The secret key, encrypted with the controller's secret key; never shown.
    pub secret_key: String,
    pub created_at_ms: u64,
}

/// Where a node downloads an artifact from.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case", tag = "from")]
pub enum ArtifactSource {
    #[default]
    Controller,
    /// A short-lived link into the provider's mirror.
    Mirror { url: String },
    /// The provider's mirror doesn't hold it yet; the node waits.
    Waiting { mirror: String },
}

/// An image or disk a node should hold, with where to get it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeArtifact<T> {
    #[serde(flatten)]
    pub artifact: T,
    #[serde(default)]
    pub source: ArtifactSource,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    pub id: Uuid,
    pub name: String,
    /// Set by the node when it starts.
    #[serde(default = "default_provider")]
    pub provider: String,
    /// A draining node gets no new tasks or warm microVMs; its running tasks finish.
    #[serde(default)]
    pub draining: bool,
    pub cpu_millis: u32,
    pub memory_mib: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_memory: Option<HostMemory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_usage: Option<HostUsage>,
    /// Pools whose snapshot the node can't prepare, with the error.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub pool_errors: HashMap<String, String>,
    #[serde(default)]
    pub vm_start_concurrency: Option<usize>,
    #[serde(default)]
    pub address: Option<IpAddr>,
    pub used_cpu_millis: u32,
    pub used_memory_mib: u32,
    pub images: HashSet<Uuid>,
    #[serde(default)]
    pub disks: HashSet<String>,
    #[serde(default)]
    pub idle_instances: HashMap<String, u32>,
    #[serde(default)]
    pub vms: Vec<MicroVm>,
    pub status: NodeStatus,
    pub last_seen_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinToken {
    pub id: Uuid,
    pub token_hash: String,
    pub expires_at_ms: u64,
    pub used_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Queued,
    Assigned,
    Running,
    Succeeded,
    Failed,
    TimedOut,
}

/// How a running task is ended early.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StopMode {
    /// Flush the guest's disks and destroy the microVM.
    Stop,
    /// Save the microVM's state with its volume, so a later task resumes it.
    Suspend,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TaskMetricPoint {
    pub elapsed_ms: u64,
    pub cpu_percent: f32,
    pub memory_percent: f32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TaskMetrics {
    pub average_cpu_percent: f32,
    pub average_memory_percent: f32,
    pub peak_memory_percent: f32,
    pub samples: Vec<TaskMetricPoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: Uuid,
    pub pool: String,
    /// Who managed the pool when the task was created, such as `plugin:python`.
    #[serde(default)]
    pub owner: Option<String>,
    pub node: Option<Uuid>,
    pub status: TaskStatus,
    pub payload: Value,
    #[serde(default)]
    pub variables: HashMap<String, String>,
    pub result: Option<Value>,
    pub error: Option<String>,
    pub created_at_ms: u64,
    pub started_at_ms: Option<u64>,
    pub finished_at_ms: Option<u64>,
    #[serde(default)]
    pub metrics: Option<TaskMetrics>,
    /// Volume attached to the task's microVM; the task runs where the volume is.
    #[serde(default)]
    pub volume: Option<String>,
    /// Requested early end, delivered to the node with its heartbeat.
    #[serde(skip)]
    pub stop: Option<StopMode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskView {
    pub id: Uuid,
    pub pool: String,
    pub owner: Option<String>,
    pub node: Option<Uuid>,
    pub status: TaskStatus,
    pub error: Option<String>,
    pub created_at_ms: u64,
    pub started_at_ms: Option<u64>,
    pub finished_at_ms: Option<u64>,
    pub metrics: Option<TaskMetrics>,
    #[serde(default)]
    pub volume: Option<String>,
}

impl From<&Task> for TaskView {
    fn from(task: &Task) -> Self {
        Self {
            id: task.id,
            pool: task.pool.clone(),
            owner: task.owner.clone(),
            node: task.node,
            status: task.status.clone(),
            error: task.error.clone(),
            created_at_ms: task.created_at_ms,
            started_at_ms: task.started_at_ms,
            finished_at_ms: task.finished_at_ms,
            metrics: task.metrics.clone(),
            volume: task.volume.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Work {
    pub task: Task,
    pub pool: Pool,
    #[serde(default)]
    pub secrets: HashMap<String, String>,
    #[serde(default)]
    pub volume: Option<Volume>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expiry {
    Requeue,
    Lost,
    TimedOut,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Cluster {
    pub images: HashMap<Uuid, Image>,
    pub pools: HashMap<String, Pool>,
    pub nodes: HashMap<Uuid, Node>,
    #[serde(default, skip_serializing)]
    pub tasks: HashMap<Uuid, Task>,
    #[serde(default)]
    pub disks: HashMap<String, Disk>,
    #[serde(default)]
    pub volumes: HashMap<String, Volume>,
    #[serde(default)]
    pub plugins: HashMap<String, PluginRecord>,
    #[serde(default)]
    pub join_tokens: HashMap<Uuid, JoinToken>,
    #[serde(default)]
    pub node_credentials: HashMap<Uuid, String>,
    #[serde(default)]
    pub api_keys: HashMap<Uuid, crate::keys::ApiKey>,
    /// Provider settings; a provider exists while a node is in it or it has settings.
    #[serde(default)]
    pub providers: HashMap<String, Provider>,
    /// Mirrors by name, which is also their bucket's name.
    #[serde(default)]
    pub mirrors: HashMap<String, Mirror>,
}

impl Node {
    pub fn online(&self, now: u64) -> bool {
        now.saturating_sub(self.last_seen_ms) < NODE_ONLINE_MS
    }

    /// Can run the pool's microVMs: online, not draining, artifacts present, big enough.
    fn can_run(&self, pool: &Pool, now: u64) -> bool {
        self.online(now)
            && !self.draining
            && self.images.contains(&pool.image)
            && pool.disks_ready(self)
            && self.cpu_millis >= pool.cpu_millis
            && self.memory_mib >= pool.memory_mib
    }

    fn fits_size(&self, pool: &Pool) -> bool {
        self.cpu_millis >= pool.cpu_millis && self.memory_mib >= pool.memory_mib
    }
}

impl Cluster {
    /// Nodes that hold the image.
    pub fn image_nodes(&self, image: Uuid) -> usize {
        self.nodes
            .values()
            .filter(|node| node.images.contains(&image))
            .count()
    }

    /// Nodes that hold the disk.
    pub fn disk_nodes(&self, key: &str) -> usize {
        self.nodes
            .values()
            .filter(|node| node.disks.contains(key))
            .count()
    }

    /// Some online node that takes work has the pool's image and disks.
    pub fn pool_ready(&self, pool: &Pool) -> bool {
        let now = now_ms();
        self.nodes.values().any(|node| node.can_run(pool, now))
    }

    pub fn provider_priority(&self, provider: &str) -> i32 {
        self.providers
            .get(provider)
            .map_or(0, |provider| provider.priority)
    }

    /// Pools a node can run, most needed first. Nodes fetch their artifacts in this order.
    pub fn pools_for_node(&self, node: Uuid) -> Vec<&Pool> {
        let Some(node) = self.nodes.get(&node) else {
            return Vec::new();
        };
        self.pools_by_demand()
            .into_iter()
            .filter(|pool| node.fits_size(pool))
            .collect()
    }

    /// All pools, most needed first: pools with queued tasks, then running tasks, then
    /// warm microVMs, then the rest.
    pub fn pools_by_demand(&self) -> Vec<&Pool> {
        let mut demand = HashMap::<&str, (usize, usize)>::new();
        for task in self.tasks.values() {
            let (queued, active) = demand.entry(task.pool.as_str()).or_default();
            match task.status {
                TaskStatus::Queued => *queued += 1,
                TaskStatus::Assigned | TaskStatus::Running => *active += 1,
                _ => {}
            }
        }
        let mut pools = self.pools.values().collect::<Vec<_>>();
        pools.sort_by_key(|pool| {
            let (queued, active) = demand.get(pool.name.as_str()).copied().unwrap_or_default();
            (
                queued == 0,
                active == 0,
                pool.warm_instances == 0,
                pool.name.clone(),
            )
        });
        pools
    }

    pub fn find_pool(&self, key: &str) -> Option<&Pool> {
        self.pools
            .get(key)
            .or_else(|| self.pools.values().find(|pool| pool.matches(key)))
    }

    /// Ready once the node holds the images and disks of every pool it can run. It runs a
    /// pool's tasks as soon as it has that pool's artifacts, ready or not.
    pub fn refresh_node(&mut self, id: Uuid) {
        let Some(node) = self.nodes.get(&id) else {
            return;
        };
        let complete = self
            .pools
            .values()
            .filter(|pool| node.fits_size(pool))
            .all(|pool| node.images.contains(&pool.image) && pool.disks_ready(node));
        self.nodes.get_mut(&id).unwrap().status = if complete {
            NodeStatus::Ready
        } else {
            NodeStatus::Syncing
        };
    }

    /// The node's work is done: it is draining and runs no task or microVM.
    pub fn drained(&self, node: &Node) -> bool {
        node.draining
            && node.vms.is_empty()
            && node.idle_instances.values().all(|count| *count == 0)
            && !self.tasks.values().any(|task| {
                task.node == Some(node.id)
                    && matches!(task.status, TaskStatus::Assigned | TaskStatus::Running)
            })
    }

    pub fn schedule(&mut self, task_id: Uuid) -> bool {
        let Some(task) = self.tasks.get(&task_id) else {
            return false;
        };
        let Some(pool) = self.pools.get(&task.pool) else {
            return false;
        };
        let active = self
            .tasks
            .values()
            .filter(|task| {
                task.pool == pool.name
                    && matches!(task.status, TaskStatus::Assigned | TaskStatus::Running)
            })
            .count();
        if pool
            .max_instances
            .is_some_and(|limit| active >= limit as usize)
        {
            return false;
        }
        let idle = self
            .nodes
            .values()
            .map(|node| node.idle_instances.get(&pool.name).copied().unwrap_or(0) as usize)
            .sum::<usize>();
        let can_start = pool
            .max_instances
            .is_none_or(|limit| active + idle < limit as usize);
        if let Some(volume) = task.volume.clone() {
            let pool = pool.clone();
            return self.schedule_with_volume(task_id, &pool, &volume, can_start);
        }

        // Packing: a node where the microVM fits in free memory beats one it would
        // overcommit; then the lowest provider priority; then a node with an idle microVM of
        // the pool; then the fullest node, so other nodes empty out and can be released.
        // When no node fits, the least overcommitted node takes the task.
        let now = now_ms();
        let Some(node_id) = self
            .nodes
            .values()
            .filter(|node| {
                let has_idle = node.idle_instances.get(&pool.name).copied().unwrap_or(0) > 0;
                node.can_run(pool, now) && (has_idle || can_start)
            })
            .map(|node| {
                let has_idle = node.idle_instances.get(&pool.name).copied().unwrap_or(0) > 0;
                let free = node.memory_mib.saturating_sub(node.used_memory_mib);
                let fits = has_idle || free >= pool.memory_mib;
                let load = if fits {
                    u64::from(free)
                } else {
                    u64::from(node.used_memory_mib) * 1000 / u64::from(node.memory_mib.max(1))
                };
                (
                    (
                        !fits,
                        self.provider_priority(&node.provider),
                        !has_idle,
                        load,
                        node.id,
                    ),
                    node.id,
                )
            })
            .min()
            .map(|(_, id)| id)
        else {
            return false;
        };
        let node = self.nodes.get_mut(&node_id).unwrap();
        let idle = node.idle_instances.entry(pool.name.clone()).or_default();
        if *idle > 0 {
            *idle -= 1;
        } else {
            node.used_cpu_millis = node.used_cpu_millis.saturating_add(pool.cpu_millis);
            node.used_memory_mib = node.used_memory_mib.saturating_add(pool.memory_mib);
        }
        let task = self.tasks.get_mut(&task_id).unwrap();
        task.node = Some(node_id);
        task.status = TaskStatus::Assigned;
        true
    }

    /// Place a task whose microVM attaches a volume.
    ///
    /// The task runs on the node that holds the volume. When that node has no free
    /// memory for the task but another online node does, the volume (with any
    /// suspended state) is moved there first and the task waits in the queue.
    /// When no node has room, the task overcommits the volume's node, like any task.
    fn schedule_with_volume(
        &mut self,
        task_id: Uuid,
        pool: &Pool,
        name: &str,
        can_start: bool,
    ) -> bool {
        let now = now_ms();
        let Some(volume) = self.volumes.get_mut(name) else {
            return false;
        };
        if let Some(migration) = &volume.migration {
            if now.saturating_sub(migration.started_at_ms) < MIGRATION_TIMEOUT_MS {
                return false;
            }
            volume.migration = None;
            volume.migration_failed_at_ms = Some(now);
            volume.migration_error = Some("the move timed out".into());
        }
        let volume = volume.clone();
        if self.tasks.values().any(|task| {
            task.id != task_id
                && task.volume.as_deref() == Some(name)
                && matches!(task.status, TaskStatus::Assigned | TaskStatus::Running)
        }) {
            return false;
        }
        let idle_on = |node: &Node| node.idle_instances.get(&pool.name).copied().unwrap_or(0);
        let usable = |node: &Node| node.can_run(pool, now) && (can_start || idle_on(node) > 0);
        let fits = |node: &Node| {
            idle_on(node) > 0
                || node.used_memory_mib.saturating_add(pool.memory_mib) <= node.memory_mib
        };
        let free = |node: &Node| node.memory_mib.saturating_sub(node.used_memory_mib);
        // A node where it fits first, then the lowest provider priority, then the roomiest
        // node (volumes stay for long); ties go to the lower ID so placement is stable.
        let priority = |node: &Node| std::cmp::Reverse(self.provider_priority(&node.provider));
        let best = |exclude: Option<Uuid>, need_fit: bool| {
            self.nodes
                .values()
                .filter(|node| Some(node.id) != exclude && usable(node))
                .filter(|node| !need_fit || fits(node))
                .max_by(|left, right| {
                    (fits(left), priority(left), free(left))
                        .cmp(&(fits(right), priority(right), free(right)))
                        .then(right.id.cmp(&left.id))
                })
                .map(|node| node.id)
        };
        let node_id = match volume.node {
            None => match best(None, false) {
                Some(node) => node,
                None => return false,
            },
            Some(home) => {
                let home_node = self.nodes.get(&home);
                if home_node.is_some_and(|node| usable(node) && fits(node)) {
                    home
                } else {
                    let home_online = home_node
                        .is_some_and(|node| now.saturating_sub(node.last_seen_ms) < NODE_ONLINE_MS);
                    let may_move = volume
                        .migration_failed_at_ms
                        .is_none_or(|failed| now.saturating_sub(failed) >= MIGRATION_RETRY_MS);
                    if home_online
                        && may_move
                        && let Some(target) = best(Some(home), true)
                    {
                        let volume = self.volumes.get_mut(name).unwrap();
                        volume.migration = Some(VolumeMigration {
                            from: home,
                            to: target,
                            started_at_ms: now,
                        });
                        volume.migration_error = None;
                        return false;
                    }
                    if home_node.is_some_and(usable) {
                        home
                    } else {
                        return false;
                    }
                }
            }
        };
        let node = self.nodes.get_mut(&node_id).unwrap();
        let idle = node.idle_instances.entry(pool.name.clone()).or_default();
        if *idle > 0 {
            *idle -= 1;
        } else {
            node.used_cpu_millis = node.used_cpu_millis.saturating_add(pool.cpu_millis);
            node.used_memory_mib = node.used_memory_mib.saturating_add(pool.memory_mib);
        }
        self.volumes.get_mut(name).unwrap().node = Some(node_id);
        let task = self.tasks.get_mut(&task_id).unwrap();
        task.node = Some(node_id);
        task.status = TaskStatus::Assigned;
        true
    }

    /// The target node holds the volume's files now.
    pub fn finish_migration(&mut self, name: &str, node: Uuid) -> bool {
        let Some(volume) = self.volumes.get_mut(name) else {
            return false;
        };
        if volume
            .migration
            .as_ref()
            .is_none_or(|move_| move_.to != node)
        {
            return false;
        }
        volume.node = Some(node);
        volume.migration = None;
        volume.migration_failed_at_ms = None;
        volume.migration_error = None;
        true
    }

    /// The volume stays where it was; its tasks start there for a while.
    pub fn fail_migration(&mut self, name: &str, node: Uuid, error: String) -> bool {
        let Some(volume) = self.volumes.get_mut(name) else {
            return false;
        };
        if volume
            .migration
            .as_ref()
            .is_none_or(|move_| move_.from != node && move_.to != node)
        {
            return false;
        }
        volume.migration = None;
        volume.migration_failed_at_ms = Some(now_ms());
        volume.migration_error = Some(error);
        true
    }

    /// Work out every node's reserved CPU and memory from what holds it: its assigned and
    /// running tasks and its warm microVMs, each at its pool's size. A reservation whose
    /// pool is gone counts nothing.
    pub fn recount_reservations(&mut self) {
        let mut used = HashMap::<Uuid, (u32, u32)>::new();
        for node in self.nodes.values() {
            let entry = used.entry(node.id).or_default();
            for (name, count) in &node.idle_instances {
                if let Some(pool) = self.pools.get(name) {
                    entry.0 = entry
                        .0
                        .saturating_add(pool.cpu_millis.saturating_mul(*count));
                    entry.1 = entry
                        .1
                        .saturating_add(pool.memory_mib.saturating_mul(*count));
                }
            }
        }
        for task in self.tasks.values() {
            if !matches!(task.status, TaskStatus::Assigned | TaskStatus::Running) {
                continue;
            }
            if let (Some(node), Some(pool)) = (task.node, self.pools.get(&task.pool))
                && let Some(entry) = used.get_mut(&node)
            {
                entry.0 = entry.0.saturating_add(pool.cpu_millis);
                entry.1 = entry.1.saturating_add(pool.memory_mib);
            }
        }
        for node in self.nodes.values_mut() {
            (node.used_cpu_millis, node.used_memory_mib) = used[&node.id];
        }
    }

    pub fn schedule_queued(&mut self) -> Vec<Task> {
        self.recount_reservations();
        let mut queued = self
            .tasks
            .values()
            .filter(|task| task.status == TaskStatus::Queued)
            .map(|task| (task.created_at_ms, task.id))
            .collect::<Vec<_>>();
        queued.sort();
        let mut scheduled = Vec::new();
        for (_, id) in queued {
            if self.schedule(id) {
                scheduled.push(self.tasks[&id].clone());
            }
        }
        scheduled
    }

    /// The task's microVM stays warm on its node, or goes. Its reservation is recounted
    /// once the task has ended or queued again (see `recount_reservations`).
    pub fn release(&mut self, task_id: Uuid, keep_idle: bool) {
        let Some(task) = self.tasks.get(&task_id) else {
            return;
        };
        if !keep_idle || !self.pools.contains_key(&task.pool) {
            return;
        }
        if let Some(node) = task.node.and_then(|node| self.nodes.get_mut(&node)) {
            *node.idle_instances.entry(task.pool.clone()).or_default() += 1;
        }
    }

    /// Ends or requeues tasks whose node went silent, and running tasks long past their
    /// pool's timeout. Tasks assigned to a node that stopped reporting queue again (the node
    /// never picked them up); running tasks fail once the node is lost, except volume tasks,
    /// which queue again and wait for their volume's node. Returns the tasks that changed
    /// and the tasks that ended (removed from the cluster).
    pub fn expire_tasks(&mut self, now: u64) -> (Vec<Task>, Vec<Task>) {
        let mut decisions = Vec::new();
        for task in self.tasks.values() {
            let silent = task
                .node
                .and_then(|node| self.nodes.get(&node))
                .map_or(u64::MAX, |node| now.saturating_sub(node.last_seen_ms));
            match task.status {
                TaskStatus::Assigned if silent >= NODE_ONLINE_MS => {
                    decisions.push((task.id, Expiry::Requeue));
                }
                TaskStatus::Running if silent >= NODE_LOST_MS => {
                    decisions.push((task.id, Expiry::Lost));
                }
                TaskStatus::Running => {
                    let limit = self
                        .pools
                        .get(&task.pool)
                        .map(|pool| pool.timeout_secs.saturating_mul(1000));
                    if let (Some(limit), Some(started)) = (limit, task.started_at_ms)
                        && now.saturating_sub(started)
                            >= limit.saturating_add(TASK_TIMEOUT_GRACE_MS)
                    {
                        decisions.push((task.id, Expiry::TimedOut));
                    }
                }
                _ => {}
            }
        }
        self.apply_expiries(decisions, now)
    }

    /// Frees an offline node's tasks at once, as if it had been lost: assigned tasks
    /// queue again, running tasks fail (volume tasks queue again).
    pub fn evict_node(&mut self, node: Uuid, now: u64) -> (Vec<Task>, Vec<Task>) {
        let decisions = self
            .tasks
            .values()
            .filter(|task| task.node == Some(node))
            .filter_map(|task| match task.status {
                TaskStatus::Assigned => Some((task.id, Expiry::Requeue)),
                TaskStatus::Running => Some((task.id, Expiry::Lost)),
                _ => None,
            })
            .collect();
        self.apply_expiries(decisions, now)
    }

    fn apply_expiries(
        &mut self,
        decisions: Vec<(Uuid, Expiry)>,
        now: u64,
    ) -> (Vec<Task>, Vec<Task>) {
        let mut changed = Vec::new();
        let mut ended = Vec::new();
        for (id, expiry) in decisions {
            self.release(id, false);
            let task = self.tasks.get_mut(&id).unwrap();
            let requeue = match expiry {
                Expiry::Requeue => true,
                Expiry::Lost => task.volume.is_some() && task.stop.is_none(),
                Expiry::TimedOut => false,
            };
            if requeue {
                tracing::info!(task = %id, "queueing a task again: its node went offline");
                task.status = TaskStatus::Queued;
                task.node = None;
                task.started_at_ms = None;
                changed.push(task.clone());
                continue;
            }
            if expiry == Expiry::TimedOut {
                task.status = TaskStatus::TimedOut;
                task.error = Some("the task exceeded its pool's timeout".into());
            } else {
                task.status = TaskStatus::Failed;
                task.error = Some("the task's node went offline".into());
            }
            task.finished_at_ms = Some(now);
            tracing::warn!(task = %id, error = ?task.error, "ending a task");
            ended.push(self.tasks.remove(&id).unwrap());
        }
        self.recount_reservations();
        (changed, ended)
    }

    pub fn add_warm_instance(&mut self, node_id: Uuid, pool_name: &str) -> bool {
        let Some(pool) = self.pools.get(pool_name) else {
            return false;
        };
        let targets = self.warm_targets(pool);
        let Some(target) = targets.get(&node_id) else {
            return false;
        };
        let active = self
            .tasks
            .values()
            .filter(|task| {
                task.pool == pool.name
                    && matches!(task.status, TaskStatus::Assigned | TaskStatus::Running)
            })
            .count() as u32;
        let idle = self
            .nodes
            .values()
            .map(|node| node.idle_instances.get(pool_name).copied().unwrap_or(0))
            .sum::<u32>();
        let warm = if pool.reuse { idle + active } else { idle };
        let local = self.warm_instances_on(node_id, pool);
        if local >= *target
            || warm >= targets.values().sum()
            || pool
                .max_instances
                .is_some_and(|limit| active + idle >= limit)
        {
            return false;
        }
        let Some(node) = self.nodes.get_mut(&node_id) else {
            return false;
        };
        if node.cpu_millis < pool.cpu_millis || node.memory_mib < pool.memory_mib {
            return false;
        }
        node.used_cpu_millis = node.used_cpu_millis.saturating_add(pool.cpu_millis);
        node.used_memory_mib = node.used_memory_mib.saturating_add(pool.memory_mib);
        *node.idle_instances.entry(pool.name.clone()).or_default() += 1;
        true
    }

    pub fn warm_instance_needed(&self, node_id: Uuid, pool_name: &str) -> bool {
        let Some(pool) = self.pools.get(pool_name) else {
            return false;
        };
        let targets = self.warm_targets(pool);
        let Some(target) = targets.get(&node_id) else {
            return false;
        };
        let active = self
            .tasks
            .values()
            .filter(|task| {
                task.pool == pool.name
                    && matches!(task.status, TaskStatus::Assigned | TaskStatus::Running)
            })
            .count() as u32;
        let idle = self
            .nodes
            .values()
            .map(|node| node.idle_instances.get(pool_name).copied().unwrap_or(0))
            .sum::<u32>();
        let warm = if pool.reuse { idle + active } else { idle };
        self.warm_instances_on(node_id, pool) < *target
            && warm < targets.values().sum()
            && pool.max_instances.is_none_or(|limit| active + idle < limit)
    }

    pub fn remove_idle_instance(&mut self, node_id: Uuid, pool_name: &str) -> bool {
        let Some(pool) = self.pools.get(pool_name) else {
            return false;
        };
        let targets = self.warm_targets(pool);
        let target = targets.get(&node_id).copied().unwrap_or(0);
        let active = self
            .tasks
            .values()
            .filter(|task| {
                task.pool == pool.name
                    && matches!(task.status, TaskStatus::Assigned | TaskStatus::Running)
            })
            .count() as u32;
        let idle = self
            .nodes
            .values()
            .map(|node| node.idle_instances.get(pool_name).copied().unwrap_or(0))
            .sum::<u32>();
        let warm = if pool.reuse { idle + active } else { idle };
        if self.warm_instances_on(node_id, pool) <= target || warm < targets.values().sum() {
            return false;
        }
        let Some(node) = self.nodes.get_mut(&node_id) else {
            return false;
        };
        let Some(idle) = node.idle_instances.get_mut(pool_name) else {
            return false;
        };
        if *idle == 0 {
            return false;
        }
        *idle -= 1;
        node.used_cpu_millis = node.used_cpu_millis.saturating_sub(pool.cpu_millis);
        node.used_memory_mib = node.used_memory_mib.saturating_sub(pool.memory_mib);
        true
    }

    /// Forget one idle instance regardless of warm targets, e.g. after a revision change.
    pub fn discard_idle_instance(&mut self, node_id: Uuid, pool_name: &str) -> bool {
        let Some(pool) = self.pools.get(pool_name) else {
            return false;
        };
        let (cpu, memory) = (pool.cpu_millis, pool.memory_mib);
        let Some(node) = self.nodes.get_mut(&node_id) else {
            return false;
        };
        let Some(idle) = node
            .idle_instances
            .get_mut(pool_name)
            .filter(|idle| **idle > 0)
        else {
            return false;
        };
        *idle -= 1;
        node.used_cpu_millis = node.used_cpu_millis.saturating_sub(cpu);
        node.used_memory_mib = node.used_memory_mib.saturating_sub(memory);
        true
    }

    fn warm_targets(&self, pool: &Pool) -> HashMap<Uuid, u32> {
        let active = self
            .tasks
            .values()
            .filter(|task| {
                task.pool == pool.name
                    && matches!(task.status, TaskStatus::Assigned | TaskStatus::Running)
            })
            .count() as u32;
        let target = if pool.reuse {
            pool.warm_instances
                .min(pool.max_instances.unwrap_or(u32::MAX))
        } else {
            pool.warm_instances.min(
                pool.max_instances
                    .map(|limit| limit.saturating_sub(active))
                    .unwrap_or(u32::MAX),
            )
        };
        // Warm microVMs live in the lowest-priority provider that can run the pool.
        let now = now_ms();
        let able = self
            .nodes
            .values()
            .filter(|node| node.can_run(pool, now))
            .collect::<Vec<_>>();
        let Some(priority) = able
            .iter()
            .map(|node| self.provider_priority(&node.provider))
            .min()
        else {
            return HashMap::new();
        };
        let mut nodes = able
            .into_iter()
            .filter(|node| self.provider_priority(&node.provider) == priority)
            .map(|node| node.id)
            .collect::<Vec<_>>();
        nodes.sort_unstable();
        let Some(count) = u32::try_from(nodes.len()).ok().filter(|count| *count > 0) else {
            return HashMap::new();
        };
        nodes
            .into_iter()
            .enumerate()
            .map(|(index, node)| {
                (
                    node,
                    target / count + u32::from(index < (target % count) as usize),
                )
            })
            .collect()
    }

    fn warm_instances_on(&self, node_id: Uuid, pool: &Pool) -> u32 {
        let idle = self
            .nodes
            .get(&node_id)
            .and_then(|node| node.idle_instances.get(&pool.name))
            .copied()
            .unwrap_or(0);
        if !pool.reuse {
            return idle;
        }
        idle + self
            .tasks
            .values()
            .filter(|task| {
                task.pool == pool.name
                    && task.node == Some(node_id)
                    && matches!(task.status, TaskStatus::Assigned | TaskStatus::Running)
            })
            .count() as u32
    }

    pub fn reset_idle_instances(&mut self, node_id: Uuid) {
        let Some(node) = self.nodes.get_mut(&node_id) else {
            return;
        };
        for (name, count) in std::mem::take(&mut node.idle_instances) {
            if let Some(pool) = self.pools.get(&name) {
                node.used_cpu_millis = node
                    .used_cpu_millis
                    .saturating_sub(pool.cpu_millis.saturating_mul(count));
                node.used_memory_mib = node
                    .used_memory_mib
                    .saturating_sub(pool.memory_mib.saturating_mul(count));
            }
        }
    }
}

/// A ready node in the default provider, for tests.
#[cfg(test)]
pub fn test_node(id: Uuid) -> Node {
    tests::node(id, Uuid::nil())
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn node(id: Uuid, image: Uuid) -> Node {
        Node {
            id,
            name: id.to_string(),
            provider: DEFAULT_PROVIDER.into(),
            draining: false,
            cpu_millis: 1000,
            memory_mib: 512,
            host_memory: None,
            host_usage: None,
            pool_errors: HashMap::new(),
            vm_start_concurrency: None,
            address: None,
            used_cpu_millis: 0,
            used_memory_mib: 0,
            images: HashSet::from([image]),
            disks: HashSet::new(),
            idle_instances: HashMap::new(),
            vms: Vec::new(),
            status: NodeStatus::Ready,
            last_seen_ms: now_ms(),
        }
    }

    fn queued(cluster: &mut Cluster, pool: &str) -> Uuid {
        let id = Uuid::new_v4();
        cluster.tasks.insert(
            id,
            Task {
                id,
                pool: pool.into(),
                owner: None,
                node: None,
                status: TaskStatus::Queued,
                payload: Value::Null,
                variables: HashMap::new(),
                result: None,
                error: None,
                created_at_ms: 0,
                started_at_ms: None,
                finished_at_ms: None,
                metrics: None,
                volume: None,
                stop: None,
            },
        );
        id
    }

    /// Two 1024 MiB nodes and a pool of 256 MiB microVMs.
    fn packing_cluster() -> (Cluster, Uuid, Uuid) {
        let image = Uuid::new_v4();
        let (first, second) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let mut cluster = Cluster::default();
        for id in [first, second] {
            let mut node = node(id, image);
            node.memory_mib = 1024;
            cluster.nodes.insert(id, node);
        }
        cluster.pools.insert(
            "p".into(),
            Pool {
                name: "p".into(),
                image,
                cpu_millis: 250,
                memory_mib: 256,
                disk_mib: 1024,
                timeout_secs: 60,
                reuse: true,
                ..Default::default()
            },
        );
        (cluster, first, second)
    }

    #[test]
    fn packs_tasks_onto_the_fullest_node_then_overcommits_the_least_loaded() {
        let (mut cluster, first, second) = packing_cluster();
        cluster.nodes.get_mut(&second).unwrap().used_memory_mib = 256;
        for _ in 0..3 {
            let task = queued(&mut cluster, "p");
            assert!(cluster.schedule(task));
            assert_eq!(
                cluster.tasks[&task].node,
                Some(second),
                "the fullest node that fits"
            );
        }
        for _ in 0..4 {
            let task = queued(&mut cluster, "p");
            assert!(cluster.schedule(task));
            assert_eq!(cluster.tasks[&task].node, Some(first));
        }
        assert_eq!(cluster.nodes[&first].used_memory_mib, 1024);
        assert_eq!(cluster.nodes[&second].used_memory_mib, 1024);
        let task = queued(&mut cluster, "p");
        assert!(cluster.schedule(task), "full nodes are overcommitted");
        let over = cluster.tasks[&task].node.unwrap();
        let task = queued(&mut cluster, "p");
        assert!(cluster.schedule(task));
        assert_ne!(
            cluster.tasks[&task].node,
            Some(over),
            "the least overcommitted node"
        );
    }

    #[test]
    fn fills_the_lower_provider_priority_first_and_overflows() {
        let (mut cluster, home, cloud) = packing_cluster();
        cluster.nodes.get_mut(&home).unwrap().provider = "home".into();
        cluster.nodes.get_mut(&cloud).unwrap().provider = "cloud".into();
        cluster.providers.insert(
            "cloud".into(),
            Provider {
                priority: 10,
                mirror: None,
            },
        );
        cluster.nodes.get_mut(&cloud).unwrap().used_memory_mib = 768;
        for _ in 0..4 {
            let task = queued(&mut cluster, "p");
            assert!(cluster.schedule(task));
            assert_eq!(cluster.tasks[&task].node, Some(home));
        }
        let task = queued(&mut cluster, "p");
        assert!(cluster.schedule(task));
        assert_eq!(
            cluster.tasks[&task].node,
            Some(cloud),
            "overflow once home is full"
        );
        let task = queued(&mut cluster, "p");
        assert!(cluster.schedule(task));
        assert_eq!(
            cluster.tasks[&task].node,
            Some(home),
            "everything full: overcommit home"
        );
    }

    #[test]
    fn skips_draining_and_offline_nodes() {
        let (mut cluster, first, second) = packing_cluster();
        cluster.nodes.get_mut(&first).unwrap().draining = true;
        cluster.nodes.get_mut(&second).unwrap().last_seen_ms = 0;
        let task = queued(&mut cluster, "p");
        assert!(!cluster.schedule(task));
        assert!(!cluster.pool_ready(&cluster.pools["p"].clone()));
        cluster.nodes.get_mut(&second).unwrap().last_seen_ms = now_ms();
        assert!(cluster.schedule(task));
        assert_eq!(cluster.tasks[&task].node, Some(second));
        cluster.pools.get_mut("p").unwrap().warm_instances = 2;
        assert!(
            !cluster.warm_instance_needed(first, "p"),
            "no warm microVMs while draining"
        );
        assert!(cluster.warm_instance_needed(second, "p"));
        assert!(!cluster.drained(&cluster.nodes[&second].clone()));
        assert!(cluster.drained(&cluster.nodes[&first].clone()));
    }

    #[test]
    fn keeps_warm_instances_in_the_lowest_priority_provider() {
        let (mut cluster, home, cloud) = packing_cluster();
        cluster.nodes.get_mut(&cloud).unwrap().provider = "cloud".into();
        cluster.providers.insert(
            "cloud".into(),
            Provider {
                priority: 10,
                mirror: None,
            },
        );
        cluster.pools.get_mut("p").unwrap().warm_instances = 2;
        assert!(!cluster.warm_instance_needed(cloud, "p"));
        assert!(cluster.add_warm_instance(home, "p"));
        assert!(cluster.add_warm_instance(home, "p"));
        assert!(!cluster.warm_instance_needed(home, "p"));
    }

    #[test]
    fn requeues_and_fails_the_tasks_of_a_silent_node() {
        let (mut cluster, first, _) = packing_cluster();
        let now = now_ms();
        let assigned = queued(&mut cluster, "p");
        let running = queued(&mut cluster, "p");
        assert!(cluster.schedule(assigned));
        assert!(cluster.schedule(running));
        assert_eq!(cluster.tasks[&running].node, Some(first));
        let task = cluster.tasks.get_mut(&running).unwrap();
        task.status = TaskStatus::Running;
        task.started_at_ms = Some(now);

        cluster.nodes.get_mut(&first).unwrap().last_seen_ms = now - NODE_ONLINE_MS;
        let (changed, ended) = cluster.expire_tasks(now);
        assert_eq!(
            changed.iter().map(|task| task.id).collect::<Vec<_>>(),
            vec![assigned]
        );
        assert!(ended.is_empty(), "running tasks get time to report");
        assert_eq!(cluster.tasks[&assigned].status, TaskStatus::Queued);
        assert_eq!(cluster.nodes[&first].used_memory_mib, 256);

        cluster.nodes.get_mut(&first).unwrap().last_seen_ms = now - NODE_LOST_MS;
        let (changed, ended) = cluster.expire_tasks(now);
        assert!(changed.is_empty());
        assert_eq!(ended[0].id, running);
        assert_eq!(ended[0].status, TaskStatus::Failed);
        assert!(!cluster.tasks.contains_key(&running));
        assert_eq!(cluster.nodes[&first].used_memory_mib, 0);
    }

    #[test]
    fn times_out_running_tasks_in_the_controller() {
        let (mut cluster, _, _) = packing_cluster();
        let now = now_ms();
        let task = queued(&mut cluster, "p");
        assert!(cluster.schedule(task));
        let running = cluster.tasks.get_mut(&task).unwrap();
        running.status = TaskStatus::Running;
        running.started_at_ms = Some(now - 60_000 - TASK_TIMEOUT_GRACE_MS + 1);
        let (changed, ended) = cluster.expire_tasks(now);
        assert!(changed.is_empty() && ended.is_empty());
        let (_, ended) = cluster.expire_tasks(now + 1);
        assert_eq!(ended[0].status, TaskStatus::TimedOut);
    }

    #[test]
    fn a_task_whose_pool_was_removed_frees_its_reservation() {
        let (mut cluster, first, _) = packing_cluster();
        let task = queued(&mut cluster, "p");
        assert!(cluster.schedule(task));
        let node = cluster.tasks[&task].node.unwrap();
        assert_eq!(cluster.nodes[&node].used_memory_mib, 256);
        cluster.pools.remove("p");
        cluster.release(task, true);
        cluster.tasks.remove(&task);
        cluster.schedule_queued();
        assert_eq!(cluster.nodes[&node].used_memory_mib, 0);
        assert_eq!(cluster.nodes[&first].used_cpu_millis, 0);
    }

    #[test]
    fn evicting_an_offline_node_frees_its_tasks() {
        let (mut cluster, first, _) = packing_cluster();
        cluster.nodes.get_mut(&first).unwrap().used_memory_mib = 512;
        let assigned = queued(&mut cluster, "p");
        let running = queued(&mut cluster, "p");
        assert!(cluster.schedule(assigned));
        assert!(cluster.schedule(running));
        cluster.tasks.get_mut(&running).unwrap().status = TaskStatus::Running;
        let (changed, ended) = cluster.evict_node(first, now_ms());
        assert_eq!(changed[0].id, assigned);
        assert_eq!(ended[0].id, running);
    }

    #[test]
    fn a_node_is_ready_once_it_holds_its_pools_artifacts() {
        let (mut cluster, first, _) = packing_cluster();
        let other = Uuid::new_v4();
        cluster.pools.insert(
            "big".into(),
            Pool {
                name: "big".into(),
                image: other,
                memory_mib: 4096,
                ..Default::default()
            },
        );
        cluster.refresh_node(first);
        assert_eq!(
            cluster.nodes[&first].status,
            NodeStatus::Ready,
            "too big pools don't count"
        );
        cluster.pools.get_mut("big").unwrap().memory_mib = 256;
        cluster.refresh_node(first);
        assert_eq!(cluster.nodes[&first].status, NodeStatus::Syncing);
        assert_eq!(
            cluster
                .pools_for_node(first)
                .iter()
                .map(|pool| pool.name.as_str())
                .collect::<Vec<_>>(),
            vec!["big", "p"]
        );
        queued(&mut cluster, "p");
        assert_eq!(
            cluster.pools_for_node(first)[0].name,
            "p",
            "pools with queued tasks first"
        );
    }

    #[test]
    fn balances_warm_instances_between_nodes() {
        let image = Uuid::new_v4();
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);
        let mut cluster = Cluster::default();
        cluster.nodes.insert(first, node(first, image));
        cluster.nodes.insert(second, node(second, image));
        cluster.pools.insert(
            "p".into(),
            Pool {
                name: "p".into(),
                image,
                warm_instances: 4,
                max_instances: None,
                cpu_millis: 250,
                memory_mib: 256,
                disk_mib: 1024,
                timeout_secs: 60,
                idle_timeout_secs: 30,
                reuse: true,
                network: false,
                ports: Vec::new(),
                managed_by: None,
                preload: Vec::new(),
                ..Default::default()
            },
        );

        for node in [first, second] {
            assert!(cluster.warm_instance_needed(node, "p"));
            assert!(cluster.add_warm_instance(node, "p"));
            assert!(cluster.warm_instance_needed(node, "p"));
            assert!(cluster.add_warm_instance(node, "p"));
            assert!(!cluster.warm_instance_needed(node, "p"));
            assert!(!cluster.add_warm_instance(node, "p"));
        }
        assert_eq!(cluster.nodes[&first].idle_instances["p"], 2);
        assert_eq!(cluster.nodes[&second].idle_instances["p"], 2);

        cluster
            .nodes
            .get_mut(&first)
            .unwrap()
            .idle_instances
            .insert("p".into(), 4);
        cluster
            .nodes
            .get_mut(&second)
            .unwrap()
            .idle_instances
            .insert("p".into(), 0);
        cluster.nodes.get_mut(&first).unwrap().used_cpu_millis = 1000;
        cluster.nodes.get_mut(&first).unwrap().used_memory_mib = 1024;
        cluster.nodes.get_mut(&second).unwrap().used_cpu_millis = 0;
        cluster.nodes.get_mut(&second).unwrap().used_memory_mib = 0;
        assert!(cluster.remove_idle_instance(first, "p"));
        assert!(!cluster.remove_idle_instance(first, "p"));
        assert!(cluster.add_warm_instance(second, "p"));
        assert!(cluster.remove_idle_instance(first, "p"));
        assert!(cluster.add_warm_instance(second, "p"));
        assert_eq!(cluster.nodes[&first].idle_instances["p"], 2);
        assert_eq!(cluster.nodes[&second].idle_instances["p"], 2);

        cluster.nodes.get_mut(&first).unwrap().images.clear();
        for _ in 0..2 {
            assert!(cluster.remove_idle_instance(first, "p"));
            assert!(cluster.add_warm_instance(second, "p"));
        }
        assert_eq!(cluster.nodes[&first].idle_instances["p"], 0);
        assert_eq!(cluster.nodes[&second].idle_instances["p"], 4);
    }

    #[test]
    fn rejects_an_instance_larger_than_a_node() {
        let image = Uuid::new_v4();
        let node_id = Uuid::new_v4();
        let task_id = Uuid::new_v4();
        let mut cluster = Cluster::default();
        cluster.nodes.insert(node_id, node(node_id, image));
        cluster.pools.insert(
            "p".into(),
            Pool {
                name: "p".into(),
                image,
                warm_instances: 1,
                max_instances: None,
                cpu_millis: 1001,
                memory_mib: 513,
                disk_mib: 1024,
                timeout_secs: 60,
                idle_timeout_secs: 30,
                reuse: true,
                network: false,
                ports: Vec::new(),
                managed_by: None,
                preload: Vec::new(),
                ..Default::default()
            },
        );
        cluster.tasks.insert(
            task_id,
            Task {
                id: task_id,
                pool: "p".into(),
                owner: None,
                node: None,
                status: TaskStatus::Queued,
                payload: Value::Null,
                variables: HashMap::new(),
                result: None,
                error: None,
                created_at_ms: 0,
                started_at_ms: None,
                finished_at_ms: None,
                metrics: None,
                volume: None,
                stop: None,
            },
        );

        assert!(!cluster.schedule(task_id));
        assert!(!cluster.add_warm_instance(node_id, "p"));
    }

    #[test]
    fn reuses_idle_capacity_without_reserving_it_twice() {
        let image = Uuid::new_v4();
        let node_id = Uuid::new_v4();
        let task_id = Uuid::new_v4();
        let mut cluster = Cluster::default();
        let mut worker = node(node_id, image);
        worker.used_cpu_millis = 250;
        worker.used_memory_mib = 256;
        worker.idle_instances.insert("p".into(), 1);
        cluster.nodes.insert(node_id, worker);
        cluster.pools.insert(
            "p".into(),
            Pool {
                name: "p".into(),
                image,
                warm_instances: 0,
                max_instances: Some(1),
                cpu_millis: 250,
                memory_mib: 256,
                disk_mib: 1024,
                timeout_secs: 60,
                idle_timeout_secs: 30,
                reuse: true,
                network: false,
                ports: Vec::new(),
                managed_by: None,
                preload: Vec::new(),
                ..Default::default()
            },
        );
        cluster.tasks.insert(
            task_id,
            Task {
                id: task_id,
                pool: "p".into(),
                owner: None,
                node: None,
                status: TaskStatus::Queued,
                payload: Value::Null,
                variables: HashMap::new(),
                result: None,
                error: None,
                created_at_ms: 0,
                started_at_ms: None,
                finished_at_ms: None,
                metrics: None,
                volume: None,
                stop: None,
            },
        );

        assert!(cluster.schedule(task_id));
        assert_eq!(cluster.nodes[&node_id].idle_instances["p"], 0);
        assert_eq!(cluster.nodes[&node_id].used_memory_mib, 256);
        cluster.release(task_id, true);
        assert_eq!(cluster.nodes[&node_id].idle_instances["p"], 1);
        assert_eq!(cluster.nodes[&node_id].used_memory_mib, 256);
    }

    fn volume_task(cluster: &mut Cluster, volume: &str) -> Uuid {
        let id = Uuid::new_v4();
        cluster.tasks.insert(
            id,
            Task {
                id,
                pool: "desk".into(),
                owner: None,
                node: None,
                status: TaskStatus::Queued,
                payload: Value::Null,
                variables: HashMap::new(),
                result: None,
                error: None,
                created_at_ms: 0,
                started_at_ms: None,
                finished_at_ms: None,
                metrics: None,
                volume: Some(volume.into()),
                stop: None,
            },
        );
        id
    }

    fn volume_cluster() -> (Cluster, Uuid, Uuid) {
        let image = Uuid::new_v4();
        let (first, second) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let mut cluster = Cluster::default();
        for id in [first, second] {
            let mut node = node(id, image);
            node.memory_mib = 8192;
            node.last_seen_ms = now_ms();
            cluster.nodes.insert(id, node);
        }
        cluster.pools.insert(
            "desk".into(),
            Pool {
                name: "desk".into(),
                image,
                cpu_millis: 1000,
                memory_mib: 2048,
                disk_mib: 1024,
                timeout_secs: 60,
                volume_mount: Some("/home".into()),
                ..Default::default()
            },
        );
        cluster.volumes.insert(
            "home".into(),
            Volume {
                name: "home".into(),
                size_mib: 1024,
                owner: None,
                node: None,
                suspended: false,
                migration: None,
                migration_failed_at_ms: None,
                migration_error: None,
                created_at_ms: 0,
            },
        );
        (cluster, first, second)
    }

    #[test]
    fn places_a_new_volume_on_the_roomiest_node_and_follows_it() {
        let (mut cluster, first, second) = volume_cluster();
        cluster.nodes.get_mut(&first).unwrap().used_memory_mib = 4096;
        let task = volume_task(&mut cluster, "home");
        assert!(cluster.schedule(task));
        assert_eq!(cluster.tasks[&task].node, Some(second));
        assert_eq!(cluster.volumes["home"].node, Some(second));

        let again = volume_task(&mut cluster, "home");
        assert!(!cluster.schedule(again), "one task per volume at a time");
        cluster.release(task, false);
        cluster.tasks.remove(&task);
        cluster.nodes.get_mut(&first).unwrap().used_memory_mib = 0;
        assert!(cluster.schedule(again));
        assert_eq!(
            cluster.tasks[&again].node,
            Some(second),
            "tasks follow the volume"
        );
    }

    #[test]
    fn moves_a_volume_to_a_node_with_room() {
        let (mut cluster, first, second) = volume_cluster();
        cluster.volumes.get_mut("home").unwrap().node = Some(first);
        cluster.nodes.get_mut(&first).unwrap().used_memory_mib = 7000;
        let task = volume_task(&mut cluster, "home");
        assert!(!cluster.schedule(task));
        let migration = cluster.volumes["home"].migration.clone().unwrap();
        assert_eq!((migration.from, migration.to), (first, second));
        assert!(!cluster.schedule(task), "the task waits for the move");
        assert!(
            !cluster.finish_migration("home", first),
            "only the target finishes"
        );
        assert!(cluster.finish_migration("home", second));
        assert!(cluster.schedule(task));
        assert_eq!(cluster.tasks[&task].node, Some(second));
    }

    #[test]
    fn overcommits_the_volume_node_when_no_node_has_room() {
        let (mut cluster, first, second) = volume_cluster();
        cluster.volumes.get_mut("home").unwrap().node = Some(first);
        cluster.nodes.get_mut(&first).unwrap().used_memory_mib = 7000;
        cluster.nodes.get_mut(&second).unwrap().used_memory_mib = 7000;
        let task = volume_task(&mut cluster, "home");
        assert!(cluster.schedule(task));
        assert_eq!(cluster.tasks[&task].node, Some(first));
        assert!(cluster.volumes["home"].migration.is_none());
    }

    #[test]
    fn waits_for_an_offline_volume_node_and_retries_failed_moves_later() {
        let (mut cluster, first, second) = volume_cluster();
        cluster.volumes.get_mut("home").unwrap().node = Some(first);
        cluster.nodes.get_mut(&first).unwrap().last_seen_ms = 0;
        let task = volume_task(&mut cluster, "home");
        assert!(!cluster.schedule(task), "the files are on the offline node");
        assert!(cluster.volumes["home"].migration.is_none());

        cluster.nodes.get_mut(&first).unwrap().last_seen_ms = now_ms();
        cluster.nodes.get_mut(&first).unwrap().used_memory_mib = 7000;
        assert!(!cluster.schedule(task));
        assert!(cluster.fail_migration("home", second, "copy failed".into()));
        assert_eq!(
            cluster.volumes["home"].migration_error.as_deref(),
            Some("copy failed")
        );
        assert!(
            cluster.schedule(task),
            "after a failed move it starts at home"
        );
        assert_eq!(cluster.tasks[&task].node, Some(first));
    }
}
