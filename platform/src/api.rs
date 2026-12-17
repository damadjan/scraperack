use std::{
    collections::{HashMap, HashSet},
    ffi::OsStr,
    net::IpAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::Result;
use axum::{
    Extension, Json, Router,
    body::{Body, Bytes},
    extract::{ConnectInfo, DefaultBodyLimit, Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    response::{IntoResponse, Response},
    routing::{any, get, post},
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    process::Command,
    sync::{Notify, RwLock},
};
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use crate::cluster::{
    ArtifactSource, Cluster, DEFAULT_PROVIDER, Disk, HostMemory, HostUsage, Image, ImageKind,
    JoinToken, MicroVm, Node, NodeArtifact, NodeStatus, Pool, Provider, StopMode, Task,
    TaskMetrics, TaskStatus, TaskView, VmStatus, Volume, Work,
};
use crate::keys;
use crate::mirrors::Mirrors;
use crate::plugins::{self, Plugins};
use crate::storage::{Database, SecretCipher, StorageSettings, StorageView};

const JOIN_TOKEN_TTL_MS: u64 = 10 * 60 * 1000;

#[derive(Clone)]
pub struct App {
    pub cluster: Arc<RwLock<Cluster>>,
    database: Database,
    pub(crate) secrets: SecretCipher,
    controller_id: Uuid,
    pub data_dir: PathBuf,
    tasks: Arc<Notify>,
    work: Arc<Notify>,
    pub plugins: Arc<Plugins>,
    imports: Arc<Imports>,
    transfers: Arc<Transfers>,
    pub mirrors: Arc<Mirrors>,
}

/// Identifies requests that arrive on a plugin's private core socket.
#[derive(Clone)]
pub struct Caller(pub String);

impl Caller {
    fn owner(&self) -> String {
        format!("plugin:{}", self.0)
    }
}

fn owner_of(caller: &Option<Extension<Caller>>) -> Option<String> {
    caller.as_ref().map(|Extension(caller)| caller.owner())
}

pub type ApiResult<T> = Result<T, (StatusCode, Json<Value>)>;

pub fn error(status: StatusCode, message: impl Into<String>) -> (StatusCode, Json<Value>) {
    (status, Json(json!({ "error": message.into() })))
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) fn secret() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

pub(crate) fn secret_hash(secret: &str) -> String {
    hex::encode(Sha256::digest(secret.as_bytes()))
}

pub(crate) fn same_hash(left: &str, right: &str) -> bool {
    left.len() == right.len()
        && left
            .bytes()
            .zip(right.bytes())
            .fold(0, |difference, (left, right)| difference | (left ^ right))
            == 0
}

async fn authenticated_node(app: &App, headers: &HeaderMap) -> ApiResult<Uuid> {
    let token = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(|| error(StatusCode::UNAUTHORIZED, "node credential required"))?;
    let hash = secret_hash(token);
    app.cluster
        .read()
        .await
        .node_credentials
        .iter()
        .find_map(|(id, expected)| same_hash(expected, &hash).then_some(*id))
        .ok_or_else(|| error(StatusCode::UNAUTHORIZED, "invalid node credential"))
}

pub async fn save(app: &App, cluster: &Cluster) -> ApiResult<()> {
    app.database.save_cluster(cluster).map_err(internal_error)
}

async fn save_task(app: &App, task: &Task) -> ApiResult<()> {
    app.database.save_task(task).map_err(internal_error)
}

pub fn internal_error(cause: impl std::fmt::Display) -> (StatusCode, Json<Value>) {
    error(StatusCode::INTERNAL_SERVER_ERROR, cause.to_string())
}

pub async fn serve(
    listen: std::net::SocketAddr,
    admin_listen: std::net::SocketAddr,
    data_dir: PathBuf,
    allow_plugin_install: bool,
) -> Result<()> {
    fs::create_dir_all(data_dir.join("images")).await?;
    fs::create_dir_all(data_dir.join("disks")).await?;
    fs::create_dir_all(data_dir.join("plugins")).await?;
    fs::create_dir_all(data_dir.join("working-dirs")).await?;
    let database = Database::open(&data_dir.join("scraperack.db"))?;
    let secrets = SecretCipher::load(&data_dir.join("task-secrets.key"))?;
    let controller_id = database.controller_id()?;
    let mut cluster = database.load_cluster()?.unwrap_or_default();
    for task in database.load_active_tasks()? {
        cluster.tasks.insert(task.id, task);
    }
    database.save_cluster(&cluster)?;
    let plugin_records = cluster.plugins.values().cloned().collect::<Vec<_>>();
    let app = App {
        cluster: Arc::new(RwLock::new(cluster)),
        database,
        secrets,
        controller_id,
        plugins: Arc::new(Plugins::new(data_dir.join("plugins"), allow_plugin_install)),
        data_dir,
        tasks: Arc::new(Notify::new()),
        work: Arc::new(Notify::new()),
        imports: Arc::default(),
        transfers: Arc::default(),
        mirrors: Arc::default(),
    };
    app.database.prune(now_ms())?;
    crate::mirrors::start_all(&app, &*app.cluster.read().await);
    let garbage_collector = app.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            interval.tick().await;
            if let Err(error) = garbage_collector.database.prune(now_ms()) {
                tracing::error!(%error, "task garbage collection failed");
            }
        }
    });
    let expiry = app.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
        loop {
            interval.tick().await;
            if let Err(error) = expire_tasks(&expiry).await {
                tracing::error!(%error, "task expiry failed");
            }
        }
    });
    let router = router(app.clone());
    app.plugins.set_router(router.clone());
    let plugins = app.plugins.clone();
    tokio::spawn(async move { plugins.start_all(plugin_records).await });

    // The public listener needs an API key; the admin listener serves the GUI
    // and key management without one, so keep it on a private address.
    let public = public_router(app.clone(), router.clone());
    let admin = router.merge(admin_router(app));
    let public_listener = TcpListener::bind(listen).await?;
    let admin_listener = TcpListener::bind(admin_listen).await?;
    tracing::info!(%listen, %admin_listen, "controller listening");
    tokio::try_join!(
        async {
            axum::serve(
                public_listener,
                public.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await
        },
        async {
            axum::serve(
                admin_listener,
                admin.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await
        },
    )?;
    Ok(())
}

/// The controller API behind the API key check.
fn public_router(app: App, router: Router) -> Router {
    router.layer(axum::middleware::from_fn_with_state(app, keys::require_key))
}

/// Routes only the admin listener serves.
fn admin_router(app: App) -> Router {
    Router::new()
        .route("/v1/keys", get(keys::list_keys).post(keys::create_key))
        .route(
            "/v1/keys/{id}",
            axum::routing::patch(keys::update_key).delete(keys::delete_key),
        )
        .route("/v1/keys/{id}/rotate", post(keys::rotate_key))
        .with_state(app)
}

fn router(app: App) -> Router {
    Router::new()
        .route("/health", get(|| async { Json(json!({ "ok": true })) }))
        .route("/v1/capacity", get(capacity).put(plugins::report_capacity))
        .route("/v1/images", get(list_images))
        .route("/v1/images/import", post(import_image))
        .route("/v1/images/imports", get(list_imports).post(create_import))
        .route(
            "/v1/images/imports/{id}",
            get(get_import).delete(delete_import),
        )
        .route(
            "/v1/images/{key}",
            axum::routing::patch(update_image).delete(delete_image),
        )
        .route(
            "/v1/working-dirs/{digest}",
            axum::routing::head(working_dir_exists).put(upload_working_dir),
        )
        .route(
            "/internal/working-dirs/{digest}",
            get(download_working_dir_for_node),
        )
        .route("/v1/pools", get(list_pools).post(create_pool))
        .route(
            "/v1/pools/{name}",
            get(get_pool).put(update_pool).delete(delete_pool),
        )
        .route("/v1/pools/{name}/restart", post(restart_pool))
        .route("/v1/disks", get(list_disks).post(upload_disk))
        .route("/v1/disks/{key}", axum::routing::delete(delete_disk))
        .route("/v1/volumes", get(list_volumes).post(create_volume))
        .route("/v1/volumes/{name}", get(get_volume).delete(delete_volume))
        .route(
            "/internal/volumes/{name}/transfer",
            get(receive_volume).put(send_volume),
        )
        .route("/internal/volumes/{name}/moved", post(volume_moved))
        .route("/internal/volumes/{name}/failed", post(volume_move_failed))
        .route("/internal/disks/{key}", get(download_disk))
        .route("/v1/plugins", get(plugins::list_plugins))
        .route("/v1/plugins/uploads", post(plugins::upload_plugin))
        .route(
            "/v1/plugins/uploads/{id}/install",
            post(plugins::install_upload),
        )
        .route(
            "/v1/plugins/{name}",
            axum::routing::delete(plugins::remove_plugin),
        )
        .route("/v1/plugins/{name}/log", get(plugins::get_plugin_log))
        .route("/v1/plugins/{name}/enable", post(plugins::enable_plugin))
        .route("/v1/plugins/{name}/disable", post(plugins::disable_plugin))
        .route(
            "/v1/plugins/{name}/rollback",
            post(plugins::rollback_plugin),
        )
        .route("/plugins/{name}/{*rest}", any(plugins::proxy))
        .route("/v1/nodes", get(list_nodes))
        .route(
            "/v1/nodes/{id}",
            axum::routing::patch(update_node).delete(delete_node),
        )
        .route("/v1/providers", get(list_providers))
        .route(
            "/v1/mirrors",
            get(crate::mirrors::list_mirrors).post(crate::mirrors::create_mirror),
        )
        .route(
            "/v1/mirrors/{name}",
            axum::routing::patch(crate::mirrors::update_mirror)
                .delete(crate::mirrors::delete_mirror),
        )
        .route(
            "/v1/providers/{name}",
            axum::routing::put(update_provider).delete(delete_provider),
        )
        .route(
            "/v1/settings/storage",
            get(get_storage_settings).put(update_storage_settings),
        )
        .route(
            "/v1/settings/timezone",
            get(get_timezone).put(update_timezone),
        )
        .route("/v1/join-tokens", post(create_join_token))
        .route("/v1/join-tokens/{id}", get(get_join_token))
        .route("/v1/vms", get(list_vms))
        .route("/v1/tasks", get(list_tasks).post(create_task))
        .route("/v1/tasks/{id}", get(get_task))
        .route("/v1/tasks/{id}/wait", get(wait_task))
        .route("/v1/tasks/{id}/payload", get(get_task_payload))
        .route("/v1/tasks/{id}/result", get(get_task_result))
        .route("/v1/tasks/{id}/logs", get(get_task_logs))
        .route("/v1/tasks/{id}/stop", post(stop_task))
        .route("/internal/images", get(node_images))
        .route("/internal/images/{id}/artifact", get(download_image))
        .route("/internal/disks", get(node_disks))
        .route("/internal/pools", get(node_pools))
        .route("/internal/volumes", get(node_volumes))
        .route("/internal/nodes/register", post(register_node))
        .route("/internal/identity", get(controller_identity))
        .route("/internal/join", post(join_cluster))
        .route("/internal/local-join", post(local_join))
        .route(
            "/internal/nodes/{id}/pools/{pool}/idle",
            get(warm_instance_needed)
                .post(add_warm_instance)
                .delete(remove_idle_instance),
        )
        .route("/internal/nodes/{id}/work", get(next_work))
        .route("/internal/nodes/{id}/vms", post(report_vm))
        .route("/internal/tasks/{id}/complete", post(complete_task))
        .layer(DefaultBodyLimit::disable())
        .with_state(app)
}

/// Frees the tasks of nodes that went silent and ends tasks long past their timeout.
async fn expire_tasks(app: &App) -> anyhow::Result<()> {
    let mut cluster = app.cluster.write().await;
    let (changed, ended) = cluster.expire_tasks(now_ms());
    if changed.is_empty() && ended.is_empty() {
        return Ok(());
    }
    let mut scheduled = cluster.schedule_queued();
    for task in changed {
        if !scheduled.iter().any(|other| other.id == task.id) {
            scheduled.push(task);
        }
    }
    app.database.save_cluster(&cluster)?;
    drop(cluster);
    app.database.save_tasks(&scheduled)?;
    for task in &ended {
        app.database.complete_task(task)?;
    }
    app.tasks.notify_waiters();
    app.work.notify_waiters();
    Ok(())
}

async fn controller_identity(State(app): State<App>) -> Json<Uuid> {
    Json(app.controller_id)
}

async fn list_images(State(app): State<App>) -> Json<Vec<ImageView>> {
    let cluster = app.cluster.read().await;
    Json(
        cluster
            .images
            .values()
            .map(|image| ImageView {
                image: image.clone(),
                nodes: cluster.image_nodes(image.id),
            })
            .collect(),
    )
}

#[derive(Serialize)]
struct ImageView {
    #[serde(flatten)]
    image: Image,
    /// Nodes that hold the image; nodes fetch the images their pools use.
    nodes: usize,
}

#[derive(Deserialize)]
struct ImportImage {
    name: String,
    reference: String,
    username: Option<String>,
    password: Option<String>,
}

/// Share of the overall import progress spent downloading layers.
const PULL_SHARE: f64 = 0.7;
/// Finished imports kept so their logs stay readable.
const KEPT_IMPORTS: usize = 50;
const IMPORT_LOG_LIMIT: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum ImportStatus {
    Running,
    Succeeded,
    Failed,
}

/// A Docker image import running in the background, with its progress and log.
#[derive(Debug, Clone, Serialize)]
struct ImportJob {
    id: Uuid,
    name: String,
    reference: String,
    status: ImportStatus,
    stage: String,
    /// Overall progress from 0 to 1, absent while it cannot be measured.
    progress: Option<f64>,
    downloaded: u64,
    total: Option<u64>,
    /// The image this import creates, registered once it succeeds.
    image: Uuid,
    error: Option<String>,
    created_at: u64,
    updated_at: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    log: String,
}

struct ImportEntry {
    job: ImportJob,
    work: PathBuf,
    task: Option<tokio::task::AbortHandle>,
}

#[derive(Default)]
struct Imports {
    jobs: std::sync::Mutex<HashMap<Uuid, ImportEntry>>,
}

/// Reports progress and output of one import.
#[derive(Clone)]
struct ImportProgress {
    imports: Arc<Imports>,
    id: Uuid,
    started: std::time::Instant,
}

impl ImportProgress {
    fn update(&self, change: impl FnOnce(&mut ImportJob)) {
        if let Some(entry) = self.imports.jobs.lock().unwrap().get_mut(&self.id) {
            change(&mut entry.job);
            entry.job.updated_at = now_ms();
        }
    }

    fn log(&self, text: impl AsRef<str>) {
        let text = text.as_ref().trim_end();
        if text.is_empty() {
            return;
        }
        let line = format!("[{:>7.1}s] {text}\n", self.started.elapsed().as_secs_f64());
        self.update(|job| {
            job.log.push_str(&line);
            if job.log.len() > IMPORT_LOG_LIMIT {
                let mut cut = job.log.len() - IMPORT_LOG_LIMIT * 3 / 4;
                while !job.log.is_char_boundary(cut) {
                    cut += 1;
                }
                job.log.replace_range(..cut, "…\n");
            }
        });
    }

    fn stage(&self, stage: &str, progress: Option<f64>) {
        self.log(format!("== {stage}"));
        self.update(|job| {
            job.stage = stage.into();
            job.progress = progress;
        });
    }

    /// Run a command, recording it and its output in the log.
    async fn run<I, S>(&self, program: &str, args: I) -> Result<String, String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let args = args
            .into_iter()
            .map(|arg| arg.as_ref().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        self.log(format!("$ {program} {}", args.join(" ")));
        let result = command(program, &args).await;
        self.log_output(&result);
        result
    }

    fn log_output(&self, result: &Result<String, String>) {
        match result {
            Ok(output) => {
                let mut start = output.len().saturating_sub(4096);
                while !output.is_char_boundary(start) {
                    start += 1;
                }
                self.log(&output[start..]);
            }
            Err(message) => self.log(format!("failed: {message}")),
        }
    }
}

fn import_view(entry: &ImportEntry, with_log: bool) -> ImportJob {
    let mut job = entry.job.clone();
    if !with_log {
        job.log.clear();
    }
    job
}

async fn list_imports(State(app): State<App>) -> Json<Vec<ImportJob>> {
    let jobs = app.imports.jobs.lock().unwrap();
    let mut jobs = jobs
        .values()
        .map(|entry| import_view(entry, false))
        .collect::<Vec<_>>();
    jobs.sort_by_key(|job| std::cmp::Reverse(job.created_at));
    Json(jobs)
}

async fn get_import(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<Json<ImportJob>> {
    app.imports
        .jobs
        .lock()
        .unwrap()
        .get(&id)
        .map(|entry| Json(import_view(entry, true)))
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "import not found"))
}

/// Cancel a running import, or dismiss a finished one.
async fn delete_import(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<StatusCode> {
    let entry = app
        .imports
        .jobs
        .lock()
        .unwrap()
        .remove(&id)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "import not found"))?;
    if entry.job.status == ImportStatus::Running {
        if let Some(task) = entry.task {
            task.abort();
        }
        fs::remove_dir_all(&entry.work).await.ok();
        if !app
            .cluster
            .read()
            .await
            .images
            .contains_key(&entry.job.image)
        {
            fs::remove_file(
                app.data_dir
                    .join("images")
                    .join(entry.job.image.to_string()),
            )
            .await
            .ok();
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Start an import in the background and return it at once.
async fn create_import(
    State(app): State<App>,
    Json(request): Json<ImportImage>,
) -> ApiResult<(StatusCode, Json<ImportJob>)> {
    let (job, _) = start_import(&app, request).await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

/// Import an image and wait until it is converted.
async fn import_image(
    State(app): State<App>,
    Json(request): Json<ImportImage>,
) -> ApiResult<(StatusCode, Json<Image>)> {
    let (_, task) = start_import(&app, request).await?;
    match task.await {
        Ok(Ok(image)) => Ok((StatusCode::CREATED, Json(image))),
        Ok(Err(message)) => Err(error(StatusCode::BAD_REQUEST, message)),
        Err(_) => Err(error(StatusCode::CONFLICT, "import was cancelled")),
    }
}

async fn start_import(
    app: &App,
    request: ImportImage,
) -> ApiResult<(ImportJob, tokio::task::JoinHandle<Result<Image, String>>)> {
    let name = request.name.trim().to_owned();
    let reference = request.reference.trim();
    let reference = reference
        .strip_prefix("http://")
        .or_else(|| reference.strip_prefix("https://"))
        .unwrap_or(reference)
        .to_owned();
    if name.is_empty() || reference.is_empty() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "name and Docker image are required",
        ));
    }
    let username = request
        .username
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    let password = request.password.filter(|value| !value.is_empty());
    if username.is_some() != password.is_some() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "registry username and password must be provided together",
        ));
    }
    let id = Uuid::new_v4();
    let work = app.data_dir.join("imports").join(id.to_string());
    let job = {
        let cluster = app.cluster.read().await;
        let mut jobs = app.imports.jobs.lock().unwrap();
        if cluster.images.values().any(|image| image.name == name)
            || jobs
                .values()
                .any(|entry| entry.job.status == ImportStatus::Running && entry.job.name == name)
        {
            return Err(error(StatusCode::CONFLICT, "image name already exists"));
        }
        let now = now_ms();
        let job = ImportJob {
            id,
            name: name.clone(),
            reference: reference.clone(),
            status: ImportStatus::Running,
            stage: "Queued".into(),
            progress: None,
            downloaded: 0,
            total: None,
            image: Uuid::new_v4(),
            error: None,
            created_at: now,
            updated_at: now,
            log: String::new(),
        };
        let mut finished = jobs
            .values()
            .filter(|entry| entry.job.status != ImportStatus::Running)
            .map(|entry| (entry.job.created_at, entry.job.id))
            .collect::<Vec<_>>();
        finished.sort();
        for (_, old) in finished.iter().rev().skip(KEPT_IMPORTS - 1) {
            jobs.remove(old);
        }
        jobs.insert(
            id,
            ImportEntry {
                job: job.clone(),
                work: work.clone(),
                task: None,
            },
        );
        job
    };
    let progress = ImportProgress {
        imports: app.imports.clone(),
        id,
        started: std::time::Instant::now(),
    };
    progress.log(format!("Importing {reference} as {name}"));
    let image_id = job.image;
    let task_app = app.clone();
    let task = tokio::spawn(async move {
        let result = run_import(
            &task_app,
            &progress,
            &name,
            &reference,
            &work,
            image_id,
            username.as_deref(),
            password.as_deref(),
        )
        .await;
        fs::remove_dir_all(&work).await.ok();
        match &result {
            Ok(_) => {
                progress.log("Imported successfully");
                progress.update(|job| {
                    job.status = ImportStatus::Succeeded;
                    job.stage = "Imported".into();
                    job.progress = Some(1.0);
                });
            }
            Err(message) => {
                progress.log(format!("Import failed: {message}"));
                progress.update(|job| {
                    job.status = ImportStatus::Failed;
                    job.error = Some(message.clone());
                });
            }
        }
        result
    });
    if let Some(entry) = app.imports.jobs.lock().unwrap().get_mut(&id) {
        entry.task = Some(task.abort_handle());
    }
    Ok((job, task))
}

#[allow(clippy::too_many_arguments)]
async fn run_import(
    app: &App,
    progress: &ImportProgress,
    name: &str,
    reference: &str,
    work: &Path,
    id: Uuid,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<Image, String> {
    fs::create_dir_all(work).await.map_err(|e| e.to_string())?;
    let (artifact, docker_source) =
        build_docker_image(progress, reference, work, username, password).await?;
    let path = app.data_dir.join("images").join(id.to_string());
    fs::rename(&artifact, &path)
        .await
        .map_err(|e| e.to_string())?;
    progress.stage("Hashing image", Some(0.96));
    let size = fs::metadata(&path).await.map_err(|e| e.to_string())?.len();
    let sha256 = hash_file(&path).await.map_err(|e| e.to_string())?;
    progress.log(format!("{size} bytes, sha256 {sha256}"));
    let image = Image {
        id,
        name: name.into(),
        sha256,
        size,
        compatible: true,
        kind: ImageKind::MicroVm,
        executor: None,
        docker_source: Some(docker_source),
    };
    let mut cluster = app.cluster.write().await;
    if cluster.images.values().any(|image| image.name == name) {
        drop(cluster);
        fs::remove_file(&path).await.ok();
        return Err("image name already exists".into());
    }
    cluster.images.insert(id, image.clone());
    save(app, &cluster)
        .await
        .map_err(|(_, Json(body))| body["error"].as_str().unwrap_or("save failed").to_owned())?;
    app.mirrors.changed.notify_waiters();
    Ok(image)
}

async fn build_docker_image(
    progress: &ImportProgress,
    reference: &str,
    work: &Path,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<(PathBuf, String), String> {
    pull_docker_image(progress, reference, work, username, password).await?;
    progress.stage("Checking image", Some(0.78));
    progress.log(format!("$ docker image inspect {reference}"));
    let inspect = command("docker", ["image", "inspect", reference]).await;
    if let Err(message) = &inspect {
        progress.log(format!("failed: {message}"));
    }
    let inspect: Vec<Value> = serde_json::from_str(&inspect?).map_err(|e| e.to_string())?;
    let platform = inspect.first().ok_or("Docker image was not found")?;
    let docker_source = platform["Id"]
        .as_str()
        .ok_or("Docker image has no content ID")?
        .to_owned();
    progress.log(format!(
        "{}/{} {docker_source}",
        platform["Os"].as_str().unwrap_or("?"),
        platform["Architecture"].as_str().unwrap_or("?")
    ));
    if platform["Os"].as_str() != Some("linux")
        || platform["Architecture"].as_str() != Some("amd64")
    {
        return Err("Docker image must be linux/amd64".into());
    }
    progress
        .run(
            "docker",
            [
                "run",
                "--rm",
                "--entrypoint",
                "/usr/bin/python3",
                reference,
                "-c",
                "import sys",
            ],
        )
        .await
        .map_err(|_| {
            "Docker image must contain /usr/bin/python3 for the Scraperack guest agent".to_string()
        })?;
    progress.stage("Exporting filesystem", Some(0.8));
    // The container is only exported, never started. Docker refuses to create one for an
    // image without an entrypoint or command, so give it the interpreter checked above.
    let container = progress
        .run(
            "docker",
            ["create", "--entrypoint", "/usr/bin/python3", reference],
        )
        .await?;
    let container = container.trim();
    let archive = work.join("rootfs.tar");
    let exported = progress
        .run("docker", ["export", "--output", path(&archive)?, container])
        .await;
    let _ = command("docker", ["rm", "-f", container]).await;
    exported?;
    progress.stage("Unpacking filesystem", Some(0.85));
    let root = work.join("rootfs");
    let state = work.join("fakeroot.state");
    fs::create_dir(&root).await.map_err(|e| e.to_string())?;
    progress
        .run(
            "fakeroot",
            [
                "-s",
                path(&state)?,
                "--",
                "tar",
                "--numeric-owner",
                "-xf",
                path(&archive)?,
                "-C",
                path(&root)?,
            ],
        )
        .await?;
    fs::remove_file(&archive).await.ok();
    progress.stage("Installing guest agent", Some(0.88));
    let agent = work.join("scraperack-init");
    fs::write(&agent, include_bytes!("../guest/scraperack-init"))
        .await
        .map_err(|e| e.to_string())?;
    install(&state, &agent, &root.join("sbin/scraperack-init"), "0755").await?;
    let config = &platform["Config"];
    let service = json!({
        "entrypoint": config["Entrypoint"].as_array().cloned().unwrap_or_default(),
        "command": config["Cmd"].as_array().cloned().unwrap_or_default(),
        "env": config["Env"].as_array().cloned().unwrap_or_default(),
        "working_dir": config["WorkingDir"].as_str().unwrap_or("/"),
    });
    if service["entrypoint"]
        .as_array()
        .is_some_and(|value| !value.is_empty())
        || service["command"]
            .as_array()
            .is_some_and(|value| !value.is_empty())
    {
        progress.log(format!("Service: {service}"));
        let service_path = work.join("scraperack-service.json");
        fs::write(&service_path, serde_json::to_vec(&service).unwrap())
            .await
            .map_err(|e| e.to_string())?;
        install(
            &state,
            &service_path,
            &root.join("etc/scraperack-service.json"),
            "0644",
        )
        .await?;
    }
    progress.stage("Building root filesystem", Some(0.9));
    let used = progress.run("du", ["-sb", path(&root)?]).await?;
    let used = used
        .split_whitespace()
        .next()
        .ok_or("could not measure Docker filesystem")?
        .parse::<u64>()
        .map_err(|e| e.to_string())?;
    let step = 16 * 1024 * 1024;
    let size = (used + used / 5 + 16 * 1024 * 1024)
        .max(64 * 1024 * 1024)
        .div_ceil(step)
        * step;
    let artifact = work.join("image.ext4");
    fs::File::create(&artifact)
        .await
        .map_err(|e| e.to_string())?
        .set_len(size)
        .await
        .map_err(|e| e.to_string())?;
    progress
        .run(
            "fakeroot",
            [
                "-i",
                path(&state)?,
                "--",
                "mkfs.ext4",
                "-q",
                "-F",
                "-d",
                path(&root)?,
                path(&artifact)?,
            ],
        )
        .await?;
    Ok((artifact, docker_source))
}

async fn pull_docker_image(
    progress: &ImportProgress,
    reference: &str,
    work: &Path,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<(), String> {
    let authfile = work.join("registry-auth.json");
    let result = pull_layers(progress, reference, work, &authfile, username, password).await;
    fs::remove_file(authfile).await.ok();
    result
}

async fn pull_layers(
    progress: &ImportProgress,
    reference: &str,
    work: &Path,
    authfile: &Path,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<(), String> {
    let mut auth = Vec::new();
    if let (Some(username), Some(password)) = (username, password) {
        progress.stage("Signing in to registry", Some(0.0));
        let registry = registry(reference);
        progress.log(format!(
            "$ skopeo login --username {username} --password-stdin {registry}"
        ));
        let login = command_input(
            "skopeo",
            [
                "login",
                "--tls-verify=false",
                "--authfile",
                path(authfile)?,
                "--username",
                username,
                "--password-stdin",
                registry,
            ],
            password,
        )
        .await;
        progress.log_output(&login);
        login?;
        auth = vec!["--authfile".to_owned(), path(authfile)?.to_owned()];
    }
    progress.stage("Pulling", None);
    // Layer sizes give the download a total to measure progress against.
    let mut inspect = vec![
        "inspect".to_owned(),
        "--override-os=linux".to_owned(),
        "--override-arch=amd64".to_owned(),
        "--tls-verify=false".to_owned(),
    ];
    inspect.extend(auth.iter().cloned());
    inspect.push(format!("docker://{reference}"));
    let total = match command("skopeo", &inspect).await {
        Ok(output) => serde_json::from_str::<Value>(&output)
            .ok()
            .and_then(|value| {
                value["LayersData"].as_array().map(|layers| {
                    (
                        layers.len(),
                        layers
                            .iter()
                            .filter_map(|layer| layer["Size"].as_u64())
                            .sum::<u64>(),
                    )
                })
            }),
        Err(message) => {
            progress.log(format!("Could not read the layer sizes: {message}"));
            None
        }
    };
    if let Some((layers, bytes)) = total {
        progress.log(format!("{layers} layers, {bytes} bytes to download"));
        progress.update(|job| {
            job.total = Some(bytes).filter(|bytes| *bytes > 0);
            job.progress = job.total.map(|_| 0.0);
        });
    }
    let layers = work.join("layers");
    fs::create_dir_all(&layers)
        .await
        .map_err(|e| e.to_string())?;
    let mut copy = vec!["copy".to_owned(), "--src-tls-verify=false".to_owned()];
    if !auth.is_empty() {
        copy.extend(["--src-authfile".to_owned(), path(authfile)?.to_owned()]);
    }
    copy.extend([
        format!("docker://{reference}"),
        format!("dir:{}", path(&layers)?),
    ]);
    let pulling = progress.run("skopeo", copy);
    tokio::pin!(pulling);
    let pulled = loop {
        tokio::select! {
            result = &mut pulling => break result,
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {
                let downloaded = directory_size(&layers).await;
                progress.update(|job| {
                    job.downloaded = downloaded;
                    if let Some(total) = job.total {
                        job.progress = Some(PULL_SHARE * (downloaded as f64 / total as f64).min(1.0));
                    }
                });
            }
        }
    };
    pulled?;
    let downloaded = directory_size(&layers).await;
    progress.update(|job| {
        job.downloaded = downloaded;
        job.total = job.total.map(|total| total.max(downloaded));
    });
    progress.stage("Loading into Docker", Some(PULL_SHARE));
    let archive = work.join("docker-image.tar");
    let packed = progress
        .run(
            "skopeo",
            [
                "copy".to_owned(),
                format!("dir:{}", path(&layers)?),
                format!("docker-archive:{}:{reference}", path(&archive)?),
            ],
        )
        .await;
    fs::remove_dir_all(&layers).await.ok();
    packed?;
    let loaded = progress
        .run("docker", ["load", "--input", path(&archive)?])
        .await;
    fs::remove_file(archive).await.ok();
    loaded.map(|_| ())
}

async fn directory_size(directory: &Path) -> u64 {
    let mut total = 0;
    if let Ok(mut entries) = fs::read_dir(directory).await {
        while let Ok(Some(entry)) = entries.next_entry().await {
            if let Ok(metadata) = entry.metadata().await {
                total += metadata.len();
            }
        }
    }
    total
}

fn registry(reference: &str) -> &str {
    let first = reference.split('/').next().unwrap_or(reference);
    if reference.contains('/')
        && (first.contains('.') || first.contains(':') || first == "localhost")
    {
        first
    } else {
        "docker.io"
    }
}

async fn install(state: &Path, source: &Path, target: &Path, mode: &str) -> Result<(), String> {
    command(
        "fakeroot",
        [
            "-i",
            path(state)?,
            "-s",
            path(state)?,
            "--",
            "install",
            "-Dm",
            mode,
            path(source)?,
            path(target)?,
        ],
    )
    .await
    .map(|_| ())
}

fn path(value: &Path) -> Result<&str, String> {
    value
        .to_str()
        .ok_or_else(|| "invalid filesystem path".into())
}

async fn command<I, S>(program: &str, args: I) -> Result<String, String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let output = Command::new(program)
        .args(args)
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|e| format!("{program}: {e}"))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
    }
    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

async fn command_input<I, S>(program: &str, args: I, input: &str) -> Result<String, String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("{program}: {e}"))?;
    child
        .stdin
        .take()
        .ok_or_else(|| format!("{program}: stdin unavailable"))?
        .write_all(input.as_bytes())
        .await
        .map_err(|e| format!("{program}: {e}"))?;
    let output = child
        .wait_with_output()
        .await
        .map_err(|e| format!("{program}: {e}"))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
    }
    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

async fn hash_file(path: &Path) -> Result<String, std::io::Error> {
    let mut file = fs::File::open(path).await?;
    let mut digest = Sha256::new();
    let mut buffer = vec![0; 1024 * 1024];
    loop {
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(hex::encode(digest.finalize()))
}

#[derive(Deserialize)]
struct UpdateImage {
    name: String,
}

async fn update_image(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
    Json(update): Json<UpdateImage>,
) -> ApiResult<Json<Image>> {
    let mut cluster = app.cluster.write().await;
    if update.name.trim().is_empty() {
        return Err(error(StatusCode::BAD_REQUEST, "image name is required"));
    }
    if cluster
        .images
        .values()
        .any(|image| image.id != id && image.name == update.name)
    {
        return Err(error(StatusCode::CONFLICT, "image name already exists"));
    }
    let image = cluster
        .images
        .get_mut(&id)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "image not found"))?;
    image.name = update.name;
    let image = image.clone();
    save(&app, &cluster).await?;
    Ok(Json(image))
}

// What nodes sync, behind their node credential.
/// The mirror the node's provider downloads from, if any.
fn node_mirror(cluster: &Cluster, node: Uuid) -> Option<String> {
    let provider = &cluster.nodes.get(&node)?.provider;
    cluster.providers.get(provider)?.mirror.clone()
}

fn source(app: &App, mirror: &Option<String>, key: String) -> ArtifactSource {
    match mirror {
        Some(mirror) => app.mirrors.source(mirror, &key),
        None => ArtifactSource::Controller,
    }
}

/// The images of the pools this node can run, most needed first, with where to get them.
async fn node_images(
    State(app): State<App>,
    headers: HeaderMap,
) -> ApiResult<Json<Vec<NodeArtifact<Image>>>> {
    let node = authenticated_node(&app, &headers).await?;
    let cluster = app.cluster.read().await;
    let mirror = node_mirror(&cluster, node);
    let mut images = Vec::<NodeArtifact<Image>>::new();
    for pool in cluster.pools_for_node(node) {
        if let Some(image) = cluster.images.get(&pool.image)
            && !images.iter().any(|known| known.artifact.id == image.id)
        {
            images.push(NodeArtifact {
                source: source(&app, &mirror, crate::mirrors::image_key(&image.sha256)),
                artifact: image.clone(),
            });
        }
    }
    Ok(Json(images))
}

/// The disks of the pools this node can run, most needed first, with where to get them.
async fn node_disks(
    State(app): State<App>,
    headers: HeaderMap,
) -> ApiResult<Json<Vec<NodeArtifact<Disk>>>> {
    let node = authenticated_node(&app, &headers).await?;
    let cluster = app.cluster.read().await;
    let mirror = node_mirror(&cluster, node);
    let mut disks = Vec::<NodeArtifact<Disk>>::new();
    for pool in cluster.pools_for_node(node) {
        for key in pool.disks.iter().map(|disk| &disk.key) {
            if let Some(disk) = cluster.disks.get(key)
                && !disks.iter().any(|known| &known.artifact.key == key)
            {
                disks.push(NodeArtifact {
                    source: source(&app, &mirror, crate::mirrors::disk_key(&disk.sha256)),
                    artifact: disk.clone(),
                });
            }
        }
    }
    Ok(Json(disks))
}

async fn node_pools(State(app): State<App>, headers: HeaderMap) -> ApiResult<Json<Vec<PoolView>>> {
    authenticated_node(&app, &headers).await?;
    Ok(list_pools(State(app)).await)
}

async fn node_volumes(State(app): State<App>, headers: HeaderMap) -> ApiResult<Json<Vec<Volume>>> {
    authenticated_node(&app, &headers).await?;
    Ok(list_volumes(State(app)).await)
}

async fn download_image(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<Response> {
    authenticated_node(&app, &headers).await?;
    if !app.cluster.read().await.images.contains_key(&id) {
        return Err(error(StatusCode::NOT_FOUND, "image not found"));
    }
    let file = fs::File::open(app.data_dir.join("images").join(id.to_string()))
        .await
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Body::from_stream(ReaderStream::new(file)).into_response())
}

fn working_dir_path(app: &App, digest: &str) -> ApiResult<PathBuf> {
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "invalid working directory hash",
        ));
    }
    Ok(app
        .data_dir
        .join("working-dirs")
        .join(format!("{digest}.zip")))
}

async fn working_dir_exists(
    State(app): State<App>,
    AxumPath(digest): AxumPath<String>,
) -> ApiResult<StatusCode> {
    if working_dir_path(&app, &digest)?.exists() {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(error(StatusCode::NOT_FOUND, "working directory not found"))
    }
}

async fn upload_working_dir(
    State(app): State<App>,
    AxumPath(digest): AxumPath<String>,
    body: Bytes,
) -> ApiResult<StatusCode> {
    let path = working_dir_path(&app, &digest)?;
    if path.exists() {
        return Ok(StatusCode::NO_CONTENT);
    }
    if hex::encode(Sha256::digest(&body)) != digest {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "working directory hash does not match content",
        ));
    }
    let temporary = path.with_extension(format!("{}.partial", Uuid::new_v4()));
    fs::write(&temporary, body)
        .await
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    fs::rename(&temporary, &path)
        .await
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(StatusCode::CREATED)
}

async fn download_working_dir_for_node(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(digest): AxumPath<String>,
) -> ApiResult<Response> {
    authenticated_node(&app, &headers).await?;
    let file = fs::File::open(working_dir_path(&app, &digest)?)
        .await
        .map_err(|cause| {
            if cause.kind() == std::io::ErrorKind::NotFound {
                error(StatusCode::NOT_FOUND, "working directory not found")
            } else {
                error(StatusCode::INTERNAL_SERVER_ERROR, cause.to_string())
            }
        })?;
    Ok(Body::from_stream(ReaderStream::new(file)).into_response())
}

async fn delete_image(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<StatusCode> {
    let mut cluster = app.cluster.write().await;
    if cluster.pools.values().any(|pool| pool.image == id) {
        return Err(error(StatusCode::CONFLICT, "image is in use"));
    }
    let image = cluster
        .images
        .remove(&id)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "image not found"))?;
    let docker_source = image.docker_source.filter(|source| {
        !cluster
            .images
            .values()
            .any(|image| image.docker_source.as_ref() == Some(source))
    });
    for node in cluster.nodes.values_mut() {
        node.images.remove(&id);
    }
    save(&app, &cluster).await?;
    drop(cluster);
    app.imports
        .jobs
        .lock()
        .unwrap()
        .retain(|_, entry| entry.job.image != id);
    fs::remove_file(app.data_dir.join("images").join(id.to_string()))
        .await
        .ok();
    if let Some(source) = docker_source {
        let _ = command("docker", ["image", "rm", "-f", source.as_str()]).await;
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct PoolView {
    #[serde(flatten)]
    pool: Pool,
    ready: bool,
}

async fn list_pools(State(app): State<App>) -> Json<Vec<PoolView>> {
    let cluster = app.cluster.read().await;
    Json(
        cluster
            .pools
            .values()
            .map(|pool| PoolView {
                ready: cluster.pool_ready(pool),
                pool: pool.clone(),
            })
            .collect(),
    )
}

async fn get_pool(
    State(app): State<App>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<Json<Pool>> {
    app.cluster
        .read()
        .await
        .pools
        .get(&name)
        .cloned()
        .map(Json)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "pool not found"))
}

fn valid_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

/// Check the pool against the cluster.
fn validate_pool(cluster: &Cluster, pool: &Pool) -> ApiResult<()> {
    if !valid_name(&pool.name) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "pool names may only contain letters, digits, '-', '_' and '.'",
        ));
    }
    let Some(image) = cluster.images.get(&pool.image) else {
        return Err(error(StatusCode::BAD_REQUEST, "unknown image"));
    };
    if !image.compatible {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "image is not Scraperack compatible",
        ));
    }
    let mut mounts = HashSet::new();
    for disk in &pool.disks {
        if !cluster.disks.contains_key(&disk.key) {
            return Err(error(
                StatusCode::BAD_REQUEST,
                format!("unknown disk {}", disk.key),
            ));
        }
        if !disk.mount.starts_with('/') || !mounts.insert(disk.mount.clone()) {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "disk mounts must be unique absolute paths",
            ));
        }
    }
    if let Some(mount) = &pool.volume_mount
        && (!mount.starts_with('/') || mount == "/" || mounts.contains(mount))
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "the volume mount must be an absolute path other than / and the disk mounts",
        ));
    }
    if pool.huge_pages && !pool.memory_mib.is_multiple_of(2) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "with huge_pages, memory_mib must be a multiple of 2",
        ));
    }
    if pool.disks.len() > 16 {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "a pool may attach at most 16 disks",
        ));
    }
    for alias in &pool.aliases {
        if let Some(other) = cluster
            .pools
            .values()
            .find(|other| other.name != pool.name && other.matches(alias))
        {
            return Err(error(
                StatusCode::CONFLICT,
                format!("alias {alias} is already used by pool {}", other.name),
            ));
        }
    }
    if pool.max_instances.is_some_and(|limit| limit == 0) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "max instances must be positive",
        ));
    }
    if pool
        .max_instances
        .is_some_and(|limit| pool.warm_instances > limit)
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "warm instances cannot exceed max instances",
        ));
    }
    if !pool.network && !pool.ports.is_empty() {
        return Err(error(StatusCode::BAD_REQUEST, "ports require networking"));
    }
    let mut names = HashSet::new();
    let mut guest_ports = HashSet::new();
    let mut host_ports = HashSet::new();
    for port in &pool.ports {
        if port.name.trim().is_empty() || !names.insert(port.name.clone()) {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "port names must be unique and non-empty",
            ));
        }
        if port.guest_port == 0 || !guest_ports.insert((port.protocol, port.guest_port)) {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "guest ports must be unique and non-zero",
            ));
        }
        if let Some(host_port) = port.host_port
            && (host_port == 0 || !host_ports.insert((port.protocol, host_port)))
        {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "host ports must be unique and non-zero",
            ));
        }
    }
    Ok(())
}

/// Plugins may only change their own pools; users may only change unmanaged ones.
fn check_owner(pool: &Pool, owner: &Option<String>) -> ApiResult<()> {
    if pool.managed_by == *owner {
        return Ok(());
    }
    Err(error(
        StatusCode::FORBIDDEN,
        match &pool.managed_by {
            Some(manager) => format!("pool is managed by {manager}"),
            None => "plugins may only change their own pools".into(),
        },
    ))
}

async fn create_pool(
    State(app): State<App>,
    caller: Option<Extension<Caller>>,
    Json(mut pool): Json<Pool>,
) -> ApiResult<(StatusCode, Json<Pool>)> {
    let mut cluster = app.cluster.write().await;
    pool.managed_by = owner_of(&caller);
    pool.revision = 0;
    if cluster.pools.contains_key(&pool.name) {
        return Err(error(StatusCode::CONFLICT, "pool already exists"));
    }
    validate_pool(&cluster, &pool)?;
    cluster.pools.insert(pool.name.clone(), pool.clone());
    let scheduled = cluster.schedule_queued();
    save(&app, &cluster).await?;
    drop(cluster);
    app.database
        .save_tasks(&scheduled)
        .map_err(internal_error)?;
    app.work.notify_waiters();
    Ok((StatusCode::CREATED, Json(pool)))
}

/// Whether a change requires new microVMs rather than reusing idle ones.
fn recycles_vms(old: &Pool, new: &Pool) -> bool {
    old.image != new.image
        || old.cpu_millis != new.cpu_millis
        || old.memory_mib != new.memory_mib
        || old.disk_mib != new.disk_mib
        || old.network != new.network
        || old.reuse != new.reuse
        || old.preload != new.preload
        || old.disks != new.disks
        || old.executor != new.executor
        || old.volume_mount != new.volume_mount
        || old.huge_pages != new.huge_pages
        || old.ports.len() != new.ports.len()
        || old.ports.iter().zip(&new.ports).any(|(left, right)| {
            left.name != right.name
                || left.guest_port != right.guest_port
                || left.host_port != right.host_port
                || left.protocol != right.protocol
        })
}

/// Bump the pool revision so nodes replace idle microVMs.
fn bump_revision(cluster: &mut Cluster, name: &str) {
    if let Some(pool) = cluster.pools.get_mut(name) {
        pool.revision += 1;
    }
}

async fn update_pool(
    State(app): State<App>,
    caller: Option<Extension<Caller>>,
    AxumPath(name): AxumPath<String>,
    Json(mut pool): Json<Pool>,
) -> ApiResult<Json<Pool>> {
    let mut cluster = app.cluster.write().await;
    let old = cluster
        .pools
        .get(&name)
        .cloned()
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "pool not found"))?;
    check_owner(&old, &owner_of(&caller))?;
    pool.name = name.clone();
    pool.managed_by = old.managed_by.clone();
    pool.revision = old.revision + u64::from(recycles_vms(&old, &pool));
    validate_pool(&cluster, &pool)?;
    cluster.pools.insert(name, pool.clone());
    let scheduled = cluster.schedule_queued();
    save(&app, &cluster).await?;
    drop(cluster);
    app.database
        .save_tasks(&scheduled)
        .map_err(internal_error)?;
    app.work.notify_waiters();
    Ok(Json(pool))
}

async fn restart_pool(
    State(app): State<App>,
    caller: Option<Extension<Caller>>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<Json<Pool>> {
    let mut cluster = app.cluster.write().await;
    let pool = cluster
        .pools
        .get(&name)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "pool not found"))?;
    check_owner(pool, &owner_of(&caller))?;
    bump_revision(&mut cluster, &name);
    let pool = cluster.pools[&name].clone();
    save(&app, &cluster).await?;
    Ok(Json(pool))
}

/// Remove a pool and release the capacity of its idle instances.
pub fn remove_pool(cluster: &mut Cluster, name: &str) -> Option<Pool> {
    let pool = cluster.pools.remove(name)?;
    for node in cluster.nodes.values_mut() {
        let idle = node.idle_instances.remove(name).unwrap_or(0);
        node.used_cpu_millis = node
            .used_cpu_millis
            .saturating_sub(pool.cpu_millis.saturating_mul(idle));
        node.used_memory_mib = node
            .used_memory_mib
            .saturating_sub(pool.memory_mib.saturating_mul(idle));
    }
    Some(pool)
}

async fn delete_pool(
    State(app): State<App>,
    caller: Option<Extension<Caller>>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<StatusCode> {
    let mut cluster = app.cluster.write().await;
    let pool = cluster
        .pools
        .get(&name)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "pool not found"))?;
    check_owner(pool, &owner_of(&caller))?;
    if cluster.tasks.values().any(|task| {
        task.pool == name
            && matches!(
                task.status,
                TaskStatus::Queued | TaskStatus::Assigned | TaskStatus::Running
            )
    }) {
        return Err(error(StatusCode::CONFLICT, "pool has active tasks"));
    }
    remove_pool(&mut cluster, &name);
    save(&app, &cluster).await?;
    Ok(StatusCode::NO_CONTENT)
}

fn valid_disk_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 128
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

#[derive(Serialize)]
struct DiskView {
    #[serde(flatten)]
    disk: Disk,
    /// Nodes that hold the disk; nodes fetch the disks their pools use.
    nodes: usize,
}

async fn list_disks(State(app): State<App>) -> Json<Vec<DiskView>> {
    let cluster = app.cluster.read().await;
    Json(
        cluster
            .disks
            .values()
            .map(|disk| DiskView {
                nodes: cluster.disk_nodes(&disk.key),
                disk: disk.clone(),
            })
            .collect(),
    )
}

/// Register an ext4 file as a content-addressed disk, moving it into the store.
pub async fn store_disk_file(app: &App, file: &Path, owner: Option<&str>) -> ApiResult<Disk> {
    let mut header = vec![0; 1082];
    let mut opened = fs::File::open(file).await.map_err(internal_error)?;
    if opened.read_exact(&mut header).await.is_err() || header[1080..1082] != [0x53, 0xef] {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "disk must be an ext4 filesystem",
        ));
    }
    drop(opened);
    let sha256 = hash_file(file).await.map_err(internal_error)?;
    let size = fs::metadata(file).await.map_err(internal_error)?.len();
    let target = app.data_dir.join("disks").join(&sha256);
    let mut cluster = app.cluster.write().await;
    if let Some(disk) = cluster.disks.get(&sha256) {
        fs::remove_file(file).await.ok();
        return Ok(disk.clone());
    }
    fs::rename(file, &target).await.map_err(internal_error)?;
    let disk = Disk {
        key: sha256.clone(),
        sha256,
        size,
        owner: owner.map(str::to_owned),
    };
    cluster.disks.insert(disk.key.clone(), disk.clone());
    save(app, &cluster).await?;
    app.mirrors.changed.notify_waiters();
    Ok(disk)
}

/// Delete a disk unless a pool still attaches it. Returns whether it was removed.
pub async fn remove_unused_disk(app: &App, key: &str) -> ApiResult<bool> {
    let mut cluster = app.cluster.write().await;
    if !cluster.disks.contains_key(key)
        || cluster
            .pools
            .values()
            .any(|pool| pool.disks.iter().any(|disk| disk.key == key))
    {
        return Ok(false);
    }
    cluster.disks.remove(key);
    for node in cluster.nodes.values_mut() {
        node.disks.remove(key);
    }
    save(app, &cluster).await?;
    drop(cluster);
    fs::remove_file(app.data_dir.join("disks").join(key))
        .await
        .ok();
    Ok(true)
}

async fn upload_disk(
    State(app): State<App>,
    caller: Option<Extension<Caller>>,
    body: Body,
) -> ApiResult<(StatusCode, Json<Disk>)> {
    let uploads = app.data_dir.join("imports");
    fs::create_dir_all(&uploads).await.map_err(internal_error)?;
    let temporary = uploads.join(format!("disk-{}", Uuid::new_v4()));
    let written = async {
        let mut file = fs::File::create(&temporary).await?;
        let mut stream = body.into_data_stream();
        while let Some(chunk) = stream.next().await {
            file.write_all(&chunk.map_err(std::io::Error::other)?)
                .await?;
        }
        file.flush().await
    }
    .await;
    if let Err(cause) = written {
        fs::remove_file(&temporary).await.ok();
        return Err(internal_error(cause));
    }
    let owner = caller.map(|Extension(caller)| caller.0);
    let stored = store_disk_file(&app, &temporary, owner.as_deref()).await;
    if stored.is_err() {
        fs::remove_file(&temporary).await.ok();
    }
    Ok((StatusCode::CREATED, Json(stored?)))
}

async fn delete_disk(
    State(app): State<App>,
    caller: Option<Extension<Caller>>,
    AxumPath(key): AxumPath<String>,
) -> ApiResult<StatusCode> {
    let mut cluster = app.cluster.write().await;
    let disk = cluster
        .disks
        .get(&key)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "disk not found"))?;
    if disk.owner != caller.map(|Extension(caller)| caller.0) {
        return Err(error(
            StatusCode::FORBIDDEN,
            "disk belongs to another owner",
        ));
    }
    if let Some(pool) = cluster
        .pools
        .values()
        .find(|pool| pool.disks.iter().any(|disk| disk.key == key))
    {
        return Err(error(
            StatusCode::CONFLICT,
            format!("disk is attached to pool {}", pool.name),
        ));
    }
    cluster.disks.remove(&key);
    for node in cluster.nodes.values_mut() {
        node.disks.remove(&key);
    }
    save(&app, &cluster).await?;
    drop(cluster);
    fs::remove_file(app.data_dir.join("disks").join(&key))
        .await
        .ok();
    Ok(StatusCode::NO_CONTENT)
}

async fn download_disk(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
) -> ApiResult<Response> {
    authenticated_node(&app, &headers).await?;
    if !valid_disk_key(&key) || !app.cluster.read().await.disks.contains_key(&key) {
        return Err(error(StatusCode::NOT_FOUND, "disk not found"));
    }
    let file = fs::File::open(app.data_dir.join("disks").join(&key))
        .await
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Body::from_stream(ReaderStream::new(file)).into_response())
}

#[derive(Serialize)]
struct JoinTokenView {
    id: Uuid,
    token: Option<String>,
    expires_at_ms: u64,
    status: &'static str,
}

async fn create_join_token(State(app): State<App>) -> ApiResult<Json<JoinTokenView>> {
    let now = now_ms();
    let token = secret();
    let join = JoinToken {
        id: Uuid::new_v4(),
        token_hash: secret_hash(&token),
        expires_at_ms: now + JOIN_TOKEN_TTL_MS,
        used_at_ms: None,
    };
    let view = JoinTokenView {
        id: join.id,
        token: Some(token),
        expires_at_ms: join.expires_at_ms,
        status: "pending",
    };
    let mut cluster = app.cluster.write().await;
    cluster
        .join_tokens
        .retain(|_, item| item.expires_at_ms + 86_400_000 >= now);
    cluster.join_tokens.insert(join.id, join);
    save(&app, &cluster).await?;
    Ok(Json(view))
}

async fn get_join_token(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<Json<JoinTokenView>> {
    let cluster = app.cluster.read().await;
    let token = cluster
        .join_tokens
        .get(&id)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "join token not found"))?;
    let status = if token.used_at_ms.is_some() {
        "used"
    } else if token.expires_at_ms <= now_ms() {
        "expired"
    } else {
        "pending"
    };
    Ok(Json(JoinTokenView {
        id,
        token: None,
        expires_at_ms: token.expires_at_ms,
        status,
    }))
}

#[derive(Deserialize)]
struct JoinRequest {
    token: String,
}

#[derive(Deserialize)]
struct LocalJoinRequest {
    id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
struct NodeCredentials {
    node_id: Uuid,
    credential: String,
}

async fn join_cluster(
    State(app): State<App>,
    Json(request): Json<JoinRequest>,
) -> ApiResult<Json<NodeCredentials>> {
    let now = now_ms();
    let hash = secret_hash(&request.token);
    let mut cluster = app.cluster.write().await;
    let id = cluster
        .join_tokens
        .values()
        .find(|token| {
            token.used_at_ms.is_none()
                && token.expires_at_ms > now
                && same_hash(&token.token_hash, &hash)
        })
        .map(|token| token.id)
        .ok_or_else(|| error(StatusCode::UNAUTHORIZED, "invalid or expired join token"))?;
    cluster.join_tokens.get_mut(&id).unwrap().used_at_ms = Some(now);
    let node_id = Uuid::new_v4();
    let credential = secret();
    cluster
        .node_credentials
        .insert(node_id, secret_hash(&credential));
    save(&app, &cluster).await?;
    Ok(Json(NodeCredentials {
        node_id,
        credential,
    }))
}

async fn local_join(
    ConnectInfo(address): ConnectInfo<std::net::SocketAddr>,
    State(app): State<App>,
    Json(request): Json<LocalJoinRequest>,
) -> ApiResult<Json<NodeCredentials>> {
    if !address.ip().is_loopback() {
        return Err(error(StatusCode::FORBIDDEN, "local enrollment only"));
    }
    let node_id = request.id.unwrap_or_else(Uuid::new_v4);
    let credential = secret();
    let mut cluster = app.cluster.write().await;
    cluster
        .node_credentials
        .insert(node_id, secret_hash(&credential));
    save(&app, &cluster).await?;
    Ok(Json(NodeCredentials {
        node_id,
        credential,
    }))
}

#[derive(Serialize)]
struct NodeView {
    #[serde(flatten)]
    node: Node,
    online: bool,
    /// Draining and nothing runs on it any more: it can be removed.
    drained: bool,
}

fn node_view(cluster: &Cluster, node: &Node) -> NodeView {
    NodeView {
        online: node.online(now_ms()),
        drained: cluster.drained(node),
        node: node.clone(),
    }
}

async fn list_nodes(State(app): State<App>) -> Json<Vec<NodeView>> {
    let cluster = app.cluster.read().await;
    Json(
        cluster
            .nodes
            .values()
            .map(|node| node_view(&cluster, node))
            .collect(),
    )
}

#[derive(Serialize)]
struct ProviderView {
    name: String,
    #[serde(flatten)]
    provider: Provider,
    nodes: usize,
}

fn provider_views(cluster: &Cluster) -> Vec<ProviderView> {
    let mut names = cluster
        .nodes
        .values()
        .map(|node| node.provider.clone())
        .chain(cluster.providers.keys().cloned())
        .collect::<Vec<_>>();
    names.sort();
    names.dedup();
    names
        .into_iter()
        .map(|name| ProviderView {
            provider: cluster.providers.get(&name).cloned().unwrap_or_default(),
            nodes: cluster
                .nodes
                .values()
                .filter(|node| node.provider == name)
                .count(),
            name,
        })
        .collect()
}

async fn list_providers(State(app): State<App>) -> Json<Vec<ProviderView>> {
    Json(provider_views(&*app.cluster.read().await))
}

async fn update_provider(
    State(app): State<App>,
    AxumPath(name): AxumPath<String>,
    Json(provider): Json<Provider>,
) -> ApiResult<Json<Provider>> {
    if !valid_name(&name) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "provider names may contain only letters, numbers, dots, dashes, and underscores",
        ));
    }
    let mut cluster = app.cluster.write().await;
    if let Some(mirror) = &provider.mirror
        && !cluster.mirrors.contains_key(mirror)
    {
        return Err(error(StatusCode::UNPROCESSABLE_ENTITY, "mirror not found"));
    }
    cluster.providers.insert(name, provider.clone());
    let scheduled = cluster.schedule_queued();
    save(&app, &cluster).await?;
    app.database
        .save_tasks(&scheduled)
        .map_err(internal_error)?;
    app.work.notify_waiters();
    Ok(Json(provider))
}

/// Forgets the provider's settings; its nodes keep the provider with the default priority.
async fn delete_provider(
    State(app): State<App>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<StatusCode> {
    let mut cluster = app.cluster.write().await;
    if cluster.providers.remove(&name).is_none() {
        return Err(error(StatusCode::NOT_FOUND, "provider has no settings"));
    }
    save(&app, &cluster).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn capacity(State(app): State<App>) -> Json<Value> {
    let cluster = app.cluster.read().await;
    let now = now_ms();
    let mut workers = cluster.nodes.values().collect::<Vec<_>>();
    workers.sort_by_key(|node| (&node.name, node.id));
    let online = |node: &Node| node.online(now);
    let ready = workers
        .iter()
        .copied()
        .filter(|node| online(node) && !node.draining)
        .collect::<Vec<_>>();
    let nodes = workers.iter().map(|node| {
        let online = online(node);
        json!({
            "name": node.name, "provider": node.provider, "draining": node.draining,
            "online": online, "status": node.status,
            "cpu_millis": node.cpu_millis, "used_cpu_millis": node.used_cpu_millis,
            "memory_mib": node.memory_mib, "used_memory_mib": node.used_memory_mib,
            "host_memory": node.host_memory,
            "host_usage": node.host_usage,
            "running": node.vms.iter().filter(|vm| matches!(vm.status, VmStatus::Running)).count(),
            "idle": node.vms.iter().filter(|vm| matches!(vm.status, VmStatus::Idle)).count(),
        })
    }).collect::<Vec<_>>();

    let mut demand = HashMap::<&str, (usize, usize)>::new();
    for task in cluster.tasks.values() {
        let (active, queued) = demand.entry(&task.pool).or_default();
        match task.status {
            TaskStatus::Assigned | TaskStatus::Running => *active += 1,
            TaskStatus::Queued => *queued += 1,
            _ => {}
        }
    }
    let mut pools = cluster.pools.values().collect::<Vec<_>>();
    pools.sort_by_key(|pool| &pool.name);
    let pools = pools
        .into_iter()
        .map(|pool| {
            let (active, queued) = demand.get(pool.name.as_str()).copied().unwrap_or_default();
            let idle: u64 = ready
                .iter()
                .map(|node| u64::from(node.idle_instances.get(&pool.name).copied().unwrap_or(0)))
                .sum();
            let has_artifacts =
                |node: &&Node| node.images.contains(&pool.image) && pool.disks_ready(node);
            let placement = if ready.is_empty() {
                Some("No ready workers")
            } else if !ready.iter().any(has_artifacts) {
                Some("Image or disks unavailable")
            } else if !ready.iter().filter(|node| has_artifacts(node)).any(|node| {
                node.cpu_millis >= pool.cpu_millis && node.memory_mib >= pool.memory_mib
            }) {
                Some("VM exceeds worker CPU or RAM")
            } else {
                None
            };
            // Nodes that keep failing to prepare the pool's snapshot: its VMs crash on start.
            let failing = ready
                .iter()
                .filter_map(|node| node.pool_errors.get(&pool.name))
                .collect::<Vec<_>>();
            let failing = failing.first().map(
                |error| json!({ "workers": failing.len(), "of": ready.len(), "error": error }),
            );
            json!({
                "name": pool.name, "label": pool.display_name.as_deref().unwrap_or(&pool.name),
                "failing": failing,
                "owner": pool.managed_by.as_deref().and_then(|owner| owner.strip_prefix("plugin:")),
                "limit": pool.max_instances,
                "active": active, "idle": idle, "queued": queued, "placement": placement,
            })
        })
        .collect::<Vec<_>>();
    Json(
        json!({ "nodes": nodes, "pools": pools, "plugins": app.plugins.capacity(&cluster.plugins) }),
    )
}

#[derive(Deserialize)]
struct UpdateNode {
    vm_start_concurrency: Option<usize>,
    /// Stop giving the node tasks and warm microVMs; `false` takes work again.
    draining: Option<bool>,
}

async fn update_node(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
    Json(request): Json<UpdateNode>,
) -> ApiResult<Json<NodeView>> {
    if request.vm_start_concurrency == Some(0) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "VM start concurrency must be at least 1",
        ));
    }
    let mut cluster = app.cluster.write().await;
    let node = cluster
        .nodes
        .get_mut(&id)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "node not found"))?;
    if let Some(concurrency) = request.vm_start_concurrency {
        node.vm_start_concurrency = Some(concurrency);
    }
    if let Some(draining) = request.draining {
        if draining != node.draining {
            tracing::info!(node = %node.name, draining, "node drain changed");
        }
        node.draining = draining;
    }
    let scheduled = cluster.schedule_queued();
    let view = node_view(&cluster, &cluster.nodes[&id]);
    save(&app, &cluster).await?;
    app.database
        .save_tasks(&scheduled)
        .map_err(internal_error)?;
    app.work.notify_waiters();
    Ok(Json(view))
}

async fn delete_node(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<StatusCode> {
    let mut cluster = app.cluster.write().await;
    let now = now_ms();
    // An online node finishes its work first (drain it); an offline node's tasks are
    // freed now: assigned tasks queue again, running tasks fail.
    let online = cluster.nodes.get(&id).is_some_and(|node| node.online(now));
    let busy = cluster.tasks.values().any(|task| {
        task.node == Some(id) && matches!(task.status, TaskStatus::Assigned | TaskStatus::Running)
    });
    if online && busy {
        return Err(error(
            StatusCode::CONFLICT,
            "node has active tasks; drain it and wait until it is drained",
        ));
    }
    let (changed, ended) = cluster.evict_node(id, now);
    if cluster.nodes.remove(&id).is_none() && !cluster.node_credentials.contains_key(&id) {
        return Err(error(StatusCode::NOT_FOUND, "node not found"));
    }
    cluster.node_credentials.remove(&id);
    // The volumes' files went with the node; their next task starts them empty.
    for volume in cluster.volumes.values_mut() {
        if volume.node == Some(id) {
            volume.node = None;
            volume.suspended = false;
        }
        if volume
            .migration
            .as_ref()
            .is_some_and(|migration| migration.from == id || migration.to == id)
        {
            volume.migration = None;
        }
    }
    let mut scheduled = cluster.schedule_queued();
    for task in changed {
        if !scheduled.iter().any(|other| other.id == task.id) {
            scheduled.push(task);
        }
    }
    save(&app, &cluster).await?;
    drop(cluster);
    app.database
        .save_tasks(&scheduled)
        .map_err(internal_error)?;
    for task in &ended {
        app.database.complete_task(task).map_err(internal_error)?;
    }
    app.tasks.notify_waiters();
    app.work.notify_waiters();
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Serialize)]
struct VmView {
    #[serde(flatten)]
    vm: MicroVm,
    node: Uuid,
    node_name: String,
    node_address: Option<IpAddr>,
    last_seen_ms: u64,
}

async fn list_vms(State(app): State<App>) -> Json<Vec<VmView>> {
    let cluster = app.cluster.read().await;
    let cutoff = now_ms().saturating_sub(10_000);
    Json(
        cluster
            .nodes
            .values()
            .filter(|node| node.last_seen_ms >= cutoff)
            .flat_map(|node| {
                node.vms.iter().cloned().map(move |vm| VmView {
                    vm,
                    node: node.id,
                    node_name: node.name.clone(),
                    node_address: node.address,
                    last_seen_ms: node.last_seen_ms,
                })
            })
            .collect(),
    )
}

async fn get_storage_settings(State(app): State<App>) -> ApiResult<Json<StorageView>> {
    app.database.settings().map(Json).map_err(internal_error)
}

async fn update_storage_settings(
    State(app): State<App>,
    Json(settings): Json<StorageSettings>,
) -> ApiResult<Json<StorageView>> {
    if !(1..=24).contains(&settings.retention_hours) || settings.max_storage_bytes == 0 {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "retention must be 1-24 hours and storage limit must be greater than zero",
        ));
    }
    app.database
        .update_settings(&settings)
        .map_err(internal_error)?;
    app.database.prune(now_ms()).map_err(internal_error)?;
    get_storage_settings(State(app)).await
}

#[derive(Serialize, Deserialize)]
struct TimezoneSetting {
    timezone: String,
}

async fn get_timezone(State(app): State<App>) -> ApiResult<Json<TimezoneSetting>> {
    let timezone = app.database.timezone().map_err(internal_error)?;
    Ok(Json(TimezoneSetting { timezone }))
}

async fn update_timezone(
    State(app): State<App>,
    Json(setting): Json<TimezoneSetting>,
) -> ApiResult<Json<TimezoneSetting>> {
    if setting.timezone.parse::<chrono_tz::Tz>().is_err() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "timezone must be an IANA name such as Europe/Sofia or UTC",
        ));
    }
    app.database
        .set_timezone(&setting.timezone)
        .map_err(internal_error)?;
    get_timezone(State(app)).await
}

#[derive(Deserialize)]
struct CreateTask {
    pool: String,
    payload: Value,
    #[serde(default)]
    variables: HashMap<String, String>,
    #[serde(default)]
    secrets: HashMap<String, String>,
    #[serde(default = "default_queue")]
    queue: bool,
    /// Volume to attach; the pool must have a volume mount.
    #[serde(default)]
    volume: Option<String>,
}

fn default_queue() -> bool {
    true
}

async fn create_task(
    State(app): State<App>,
    caller: Option<Extension<Caller>>,
    Json(request): Json<CreateTask>,
) -> ApiResult<(StatusCode, Json<TaskView>)> {
    if let Some(working_dir) = request.payload.get("working_dir") {
        let digest = working_dir.as_str().ok_or_else(|| {
            error(
                StatusCode::BAD_REQUEST,
                "working directory hash must be a string",
            )
        })?;
        if !working_dir_path(&app, digest)?.exists() {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "working directory was not uploaded",
            ));
        }
    }
    let mut cluster = app.cluster.write().await;
    let target = request.pool.as_str();
    let pool = cluster
        .find_pool(target)
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, format!("unknown pool {target}")))?;
    if pool.executor.is_empty() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "pool has no executor; it only provides microVMs",
        ));
    }
    let pool_name = pool.name.clone();
    let owner = pool.managed_by.clone();
    if let Some(name) = &request.volume {
        if pool.volume_mount.is_none() {
            return Err(error(StatusCode::BAD_REQUEST, "pool has no volume mount"));
        }
        let volume = cluster
            .volumes
            .get(name)
            .ok_or_else(|| error(StatusCode::BAD_REQUEST, format!("unknown volume {name}")))?;
        if volume.owner.is_some() && volume.owner != owner_of(&caller) {
            return Err(error(
                StatusCode::FORBIDDEN,
                "volume belongs to another owner",
            ));
        }
        if cluster.tasks.values().any(|task| {
            task.volume.as_deref() == Some(name.as_str())
                && matches!(
                    task.status,
                    TaskStatus::Queued | TaskStatus::Assigned | TaskStatus::Running
                )
        }) {
            return Err(error(
                StatusCode::CONFLICT,
                "volume is attached to another active task",
            ));
        }
    }
    let id = Uuid::new_v4();
    let task = Task {
        id,
        pool: pool_name,
        owner,
        node: None,
        status: TaskStatus::Queued,
        payload: request.payload,
        variables: request.variables,
        result: None,
        error: None,
        created_at_ms: now_ms(),
        started_at_ms: None,
        finished_at_ms: None,
        metrics: None,
        volume: request.volume,
        stop: None,
    };
    let secrets = app
        .secrets
        .encrypt(id, &request.secrets)
        .map_err(internal_error)?;
    if !app
        .database
        .insert_task(&task, &secrets)
        .map_err(internal_error)?
    {
        return Err(error(
            StatusCode::INSUFFICIENT_STORAGE,
            "controller task storage is full",
        ));
    }
    cluster.tasks.insert(id, task);
    if !cluster.schedule(id) && !request.queue {
        cluster.tasks.remove(&id);
        app.database.delete_task(id).map_err(internal_error)?;
        return Err(error(StatusCode::SERVICE_UNAVAILABLE, "cluster is full"));
    }
    let task = cluster.tasks[&id].clone();
    save_task(&app, &task).await?;
    drop(cluster);
    app.work.notify_waiters();
    Ok((StatusCode::ACCEPTED, Json(TaskView::from(&task))))
}

#[derive(Deserialize)]
struct ListTasks {
    limit: Option<usize>,
    /// Comma-separated pool names.
    pool: Option<String>,
    /// Pool owner, such as `plugin:python`.
    owner: Option<String>,
    /// Comma-separated task ids, at most 500; unknown ids are left out.
    ids: Option<String>,
}

const MAX_LISTED_IDS: usize = 500;

async fn list_tasks(
    State(app): State<App>,
    Query(query): Query<ListTasks>,
) -> ApiResult<Json<Vec<TaskView>>> {
    let pools = query.pool.as_deref().map(|pools| {
        pools
            .split(',')
            .map(str::trim)
            .filter(|pool| !pool.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>()
    });
    let ids = query
        .ids
        .as_deref()
        .map(|ids| {
            let ids = ids
                .split(',')
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(|id| {
                    Uuid::parse_str(id).map_err(|_| {
                        error(StatusCode::BAD_REQUEST, format!("invalid task id {id}"))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            if ids.len() > MAX_LISTED_IDS {
                return Err(error(
                    StatusCode::BAD_REQUEST,
                    format!("at most {MAX_LISTED_IDS} ids at a time"),
                ));
            }
            Ok(ids)
        })
        .transpose()?;
    app.database
        .list_tasks(
            query.limit,
            pools.as_deref(),
            query.owner.as_deref(),
            ids.as_deref(),
        )
        .map(Json)
        .map_err(internal_error)
}

async fn get_task(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<Json<TaskView>> {
    app.database
        .task(id)
        .map_err(internal_error)?
        .map(|task| Json(TaskView::from(&task)))
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "task not found"))
}

async fn wait_task(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<Json<TaskView>> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(25);
    loop {
        let notified = app.tasks.notified();
        let task = app
            .database
            .task(id)
            .map_err(internal_error)?
            .ok_or_else(|| error(StatusCode::NOT_FOUND, "task not found"))?;
        if matches!(
            task.status,
            TaskStatus::Succeeded | TaskStatus::Failed | TaskStatus::TimedOut
        ) || tokio::time::Instant::now() >= deadline
        {
            return Ok(Json(TaskView::from(&task)));
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            return get_task(State(app), AxumPath(id)).await;
        }
    }
}

#[derive(Serialize)]
struct TaskResult {
    status: TaskStatus,
    value: Option<Value>,
    error: Option<String>,
}

#[derive(Serialize)]
struct TaskLogs {
    stdout: String,
    stderr: String,
}

async fn get_task_payload(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<Json<Value>> {
    app.database
        .task(id)
        .map_err(internal_error)?
        .map(|task| Json(task.payload))
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "task not found"))
}

async fn get_task_result(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<Json<TaskResult>> {
    let task = app
        .database
        .task(id)
        .map_err(internal_error)?
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "task not found"))?;
    if !matches!(
        task.status,
        TaskStatus::Succeeded | TaskStatus::Failed | TaskStatus::TimedOut
    ) {
        return Err(error(StatusCode::CONFLICT, "task is not finished"));
    }
    let value = task
        .result
        .as_ref()
        .and_then(|result| result.get("value"))
        .cloned();
    Ok(Json(TaskResult {
        status: task.status,
        value,
        error: task.error,
    }))
}

async fn get_task_logs(
    State(app): State<App>,
    AxumPath(id): AxumPath<Uuid>,
) -> ApiResult<Json<TaskLogs>> {
    let task = app
        .database
        .task(id)
        .map_err(internal_error)?
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "task not found"))?;
    let output = task.result.as_ref();
    Ok(Json(TaskLogs {
        stdout: output
            .and_then(|result| result.get("stdout"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .into(),
        stderr: output
            .and_then(|result| result.get("stderr"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .into(),
    }))
}

#[derive(Deserialize, Default)]
struct StopTask {
    /// Save the microVM's state with the task's volume instead of discarding it.
    #[serde(default)]
    suspend: bool,
}

/// End a task early. Queued tasks end at once; running ones end on their node
/// within a heartbeat, either destroyed or, with `suspend`, saved with their volume.
async fn stop_task(
    State(app): State<App>,
    caller: Option<Extension<Caller>>,
    AxumPath(id): AxumPath<Uuid>,
    body: Option<Json<StopTask>>,
) -> ApiResult<(StatusCode, Json<TaskView>)> {
    let request = body.map(|Json(body)| body).unwrap_or_default();
    let mut cluster = app.cluster.write().await;
    let Some(task) = cluster.tasks.get_mut(&id) else {
        drop(cluster);
        return match app.database.task(id).map_err(internal_error)? {
            Some(task) => Ok((StatusCode::OK, Json(TaskView::from(&task)))),
            None => Err(error(StatusCode::NOT_FOUND, "task not found")),
        };
    };
    if caller.is_some() && task.owner != owner_of(&caller) {
        return Err(error(
            StatusCode::FORBIDDEN,
            "task belongs to another owner",
        ));
    }
    if request.suspend && task.volume.is_none() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "only tasks with a volume can be suspended",
        ));
    }
    if task.status == TaskStatus::Running {
        task.stop = Some(if request.suspend {
            StopMode::Suspend
        } else {
            StopMode::Stop
        });
        let view = TaskView::from(&*task);
        return Ok((StatusCode::ACCEPTED, Json(view)));
    }
    // Not on a node yet: end it here.
    task.status = TaskStatus::Failed;
    task.error = Some("stopped before it started".into());
    task.finished_at_ms = Some(now_ms());
    let assigned = task.node.is_some();
    if assigned {
        cluster.release(id, false);
    }
    let task = cluster.tasks.remove(&id).unwrap();
    let scheduled = cluster.schedule_queued();
    save(&app, &cluster).await?;
    drop(cluster);
    app.database
        .save_tasks(&scheduled)
        .map_err(internal_error)?;
    let task = app.database.complete_task(&task).map_err(internal_error)?;
    app.tasks.notify_waiters();
    app.work.notify_waiters();
    Ok((StatusCode::OK, Json(TaskView::from(&task))))
}

#[derive(Deserialize)]
struct RegisterNode {
    id: Option<Uuid>,
    name: String,
    provider: String,
    /// Images and disks the node holds and verified.
    images: HashSet<Uuid>,
    disks: HashSet<String>,
    cpu_millis: u32,
    memory_mib: u32,
    host_memory: Option<HostMemory>,
    #[serde(default)]
    host_usage: Option<HostUsage>,
    #[serde(default)]
    pool_errors: HashMap<String, String>,
    #[serde(default)]
    vm_start_concurrency: Option<usize>,
    address: Option<IpAddr>,
    #[serde(default)]
    reset_idle: bool,
    #[serde(default)]
    vms: Vec<MicroVm>,
    /// Tasks the node is working on; older nodes leave it out.
    #[serde(default)]
    tasks: Option<Vec<Uuid>>,
}

#[derive(Serialize)]
struct Registered {
    #[serde(flatten)]
    node: Node,
    /// Running tasks on this node that should end early.
    stops: Vec<StopCommand>,
}

#[derive(Serialize)]
struct StopCommand {
    task: Uuid,
    mode: StopMode,
}

/// Grace period for a picked-up task to show up in its node's reports.
const TASK_REPORT_GRACE_MS: u64 = 15_000;

async fn register_node(
    State(app): State<App>,
    headers: HeaderMap,
    Json(request): Json<RegisterNode>,
) -> ApiResult<Json<Registered>> {
    let authenticated = authenticated_node(&app, &headers).await?;
    if request.id != Some(authenticated) {
        return Err(error(StatusCode::FORBIDDEN, "node identity mismatch"));
    }
    if !valid_name(&request.provider) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "provider names may contain only letters, numbers, dots, dashes, and underscores",
        ));
    }
    let mut cluster = app.cluster.write().await;
    let id = authenticated;
    let images = request
        .images
        .into_iter()
        .filter(|image| cluster.images.contains_key(image))
        .collect::<HashSet<_>>();
    let disks = request
        .disks
        .into_iter()
        .filter(|key| cluster.disks.contains_key(key))
        .collect::<HashSet<_>>();
    let node = cluster.nodes.entry(id).or_insert_with(|| Node {
        id,
        name: request.name.clone(),
        provider: DEFAULT_PROVIDER.into(),
        draining: false,
        cpu_millis: request.cpu_millis,
        memory_mib: request.memory_mib,
        host_memory: None,
        host_usage: None,
        pool_errors: HashMap::new(),
        vm_start_concurrency: None,
        address: request.address,
        used_cpu_millis: 0,
        used_memory_mib: 0,
        images: Default::default(),
        disks: Default::default(),
        idle_instances: Default::default(),
        vms: Default::default(),
        status: NodeStatus::Syncing,
        last_seen_ms: now_ms(),
    });
    node.name = request.name;
    node.provider = request.provider;
    node.images = images;
    node.disks = disks;
    node.cpu_millis = request.cpu_millis;
    node.memory_mib = request.memory_mib;
    node.host_memory = request
        .host_memory
        .filter(|memory| memory.total_kib > 0 && memory.available_kib <= memory.total_kib);
    node.pool_errors = request
        .pool_errors
        .into_iter()
        .take(64)
        .map(|(pool, error)| (pool, error.chars().take(200).collect()))
        .collect();
    node.host_usage = request.host_usage.map(|mut usage| {
        usage.cpu_busy_permille = usage.cpu_busy_permille.filter(|busy| *busy <= 1000);
        if usage.disk_total_bytes.unwrap_or(0) == 0
            || usage.disk_available_bytes > usage.disk_total_bytes
        {
            usage.disk_total_bytes = None;
            usage.disk_available_bytes = None;
        }
        usage
    });
    if node.vm_start_concurrency.is_none() {
        node.vm_start_concurrency = request.vm_start_concurrency.map(|value| value.max(1));
    }
    node.address = request.address;
    node.last_seen_ms = now_ms();
    node.vms = request.vms;
    if request.reset_idle {
        cluster.reset_idle_instances(id);
    }
    // A running task the node no longer works on (its microVM ended without a result, or the
    // node restarted) would otherwise stay running forever. Volume tasks start again, unless
    // they were being stopped; other tasks fail.
    let mut changed = Vec::new();
    let mut ended = Vec::new();
    if let Some(working) = &request.tasks {
        let now = now_ms();
        let lost = cluster
            .tasks
            .values()
            .filter(|task| {
                task.node == Some(id)
                    && task.status == TaskStatus::Running
                    && !working.contains(&task.id)
                    && task
                        .started_at_ms
                        .is_none_or(|started| now.saturating_sub(started) > TASK_REPORT_GRACE_MS)
            })
            .map(|task| task.id)
            .collect::<Vec<_>>();
        for task_id in lost {
            cluster.release(task_id, false);
            let task = cluster.tasks.get_mut(&task_id).unwrap();
            if task.volume.is_none() || task.stop.is_some() {
                task.status = TaskStatus::Failed;
                task.error = Some(if task.stop.is_some() {
                    "the node lost the task while stopping it".into()
                } else {
                    "the node lost the task: its microVM ended without a result".into()
                });
                task.finished_at_ms = Some(now);
                tracing::warn!(task = %task_id, node = %id, "failing a task its node lost");
                ended.push(cluster.tasks.remove(&task_id).unwrap());
            } else {
                tracing::info!(task = %task_id, node = %id, "restarting a volume task its node lost");
                task.status = TaskStatus::Queued;
                task.node = None;
                task.started_at_ms = None;
                changed.push(task.clone());
            }
        }
    }
    cluster.refresh_node(id);
    let mut scheduled = cluster.schedule_queued();
    for task in changed {
        if !scheduled.iter().any(|other| other.id == task.id) {
            scheduled.push(task);
        }
    }
    let stops = cluster
        .tasks
        .values()
        .filter(|task| task.node == Some(id) && task.status == TaskStatus::Running)
        .filter_map(|task| {
            task.stop.map(|mode| StopCommand {
                task: task.id,
                mode,
            })
        })
        .collect();
    let node = cluster.nodes[&id].clone();
    save(&app, &cluster).await?;
    drop(cluster);
    app.database
        .save_tasks(&scheduled)
        .map_err(internal_error)?;
    for task in &ended {
        app.database.complete_task(task).map_err(internal_error)?;
    }
    if !ended.is_empty() {
        app.tasks.notify_waiters();
    }
    app.work.notify_waiters();
    Ok(Json(Registered { node, stops }))
}

/// A node reports one VM as soon as it starts running a task, ahead of its heartbeat.
async fn report_vm(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
    Json(vm): Json<MicroVm>,
) -> ApiResult<StatusCode> {
    if authenticated_node(&app, &headers).await? != id {
        return Err(error(StatusCode::FORBIDDEN, "node identity mismatch"));
    }
    let mut cluster = app.cluster.write().await;
    let node = cluster
        .nodes
        .get_mut(&id)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "node not found"))?;
    node.vms.retain(|existing| existing.id != vm.id);
    node.vms.push(vm);
    node.vms.sort_by_key(|vm| vm.id);
    Ok(StatusCode::NO_CONTENT)
}

async fn warm_instance_needed(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath((id, pool)): AxumPath<(Uuid, String)>,
) -> ApiResult<Json<bool>> {
    if authenticated_node(&app, &headers).await? != id {
        return Err(error(StatusCode::FORBIDDEN, "node identity mismatch"));
    }
    Ok(Json(
        app.cluster.read().await.warm_instance_needed(id, &pool),
    ))
}

async fn add_warm_instance(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath((id, pool)): AxumPath<(Uuid, String)>,
) -> ApiResult<Json<bool>> {
    if authenticated_node(&app, &headers).await? != id {
        return Err(error(StatusCode::FORBIDDEN, "node identity mismatch"));
    }
    let mut cluster = app.cluster.write().await;
    let added = cluster.add_warm_instance(id, &pool);
    if added {
        let scheduled = cluster.schedule_queued();
        save(&app, &cluster).await?;
        app.database
            .save_tasks(&scheduled)
            .map_err(internal_error)?;
        app.work.notify_waiters();
    }
    Ok(Json(added))
}

#[derive(Deserialize)]
struct RemoveIdle {
    #[serde(default)]
    force: bool,
}

async fn remove_idle_instance(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath((id, pool)): AxumPath<(Uuid, String)>,
    Query(query): Query<RemoveIdle>,
) -> ApiResult<Json<bool>> {
    if authenticated_node(&app, &headers).await? != id {
        return Err(error(StatusCode::FORBIDDEN, "node identity mismatch"));
    }
    let mut cluster = app.cluster.write().await;
    let removed = if query.force {
        cluster.discard_idle_instance(id, &pool)
    } else {
        cluster.remove_idle_instance(id, &pool)
    };
    if removed {
        let scheduled = cluster.schedule_queued();
        save(&app, &cluster).await?;
        app.database
            .save_tasks(&scheduled)
            .map_err(internal_error)?;
        app.work.notify_waiters();
    }
    Ok(Json(removed))
}

async fn next_work(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
    Query(query): Query<NextWork>,
) -> ApiResult<Json<Option<Work>>> {
    if authenticated_node(&app, &headers).await? != id {
        return Err(error(StatusCode::FORBIDDEN, "node identity mismatch"));
    }
    let deadline =
        tokio::time::Instant::now() + std::time::Duration::from_millis(query.wait_ms.min(2_000));
    loop {
        let notified = app.work.notified();
        let work = {
            let mut guard = app.cluster.write().await;
            let cluster = &mut *guard;
            if !cluster.nodes.contains_key(&id) {
                return Err(error(StatusCode::NOT_FOUND, "node not found"));
            }
            let task = cluster
                .tasks
                .values_mut()
                .find(|task| task.node == Some(id) && task.status == TaskStatus::Assigned)
                .map(|task| {
                    task.status = TaskStatus::Running;
                    task.started_at_ms = Some(now_ms());
                    task.clone()
                });
            task.map(|task| {
                // The node resumes a suspended microVM once; its saved state goes then.
                let volume = task
                    .volume
                    .as_ref()
                    .and_then(|name| cluster.volumes.get_mut(name))
                    .map(|volume| {
                        let view = volume.clone();
                        volume.suspended = false;
                        view
                    });
                Work {
                    pool: cluster.pools[&task.pool].clone(),
                    task,
                    secrets: HashMap::new(),
                    volume,
                }
            })
        };
        if let Some(mut work) = work {
            if work.volume.is_some() {
                save(&app, &*app.cluster.read().await).await?;
            }
            save_task(&app, &work.task).await?;
            let encrypted = app
                .database
                .task_secrets(work.task.id)
                .map_err(internal_error)?
                .unwrap_or_default();
            work.secrets = app
                .secrets
                .decrypt(work.task.id, &encrypted)
                .map_err(internal_error)?;
            return Ok(Json(Some(work)));
        }
        if query.wait_ms == 0 || tokio::time::timeout_at(deadline, notified).await.is_err() {
            return Ok(Json(None));
        }
    }
}

#[derive(Deserialize)]
struct NextWork {
    #[serde(default)]
    wait_ms: u64,
}

#[derive(Deserialize)]
struct CompleteTask {
    result: Option<Value>,
    error: Option<String>,
    timed_out: Option<bool>,
    #[serde(default)]
    metrics: Option<TaskMetrics>,
    #[serde(default)]
    keep_idle: bool,
}

async fn complete_task(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
    Json(request): Json<CompleteTask>,
) -> ApiResult<StatusCode> {
    let node = authenticated_node(&app, &headers).await?;
    let mut cluster = app.cluster.write().await;
    let task = cluster
        .tasks
        .get_mut(&id)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "task not found"))?;
    if task.node != Some(node) {
        return Err(error(StatusCode::FORBIDDEN, "task belongs to another node"));
    }
    task.status = if request.timed_out.unwrap_or(false) {
        TaskStatus::TimedOut
    } else if request.error.is_some() {
        TaskStatus::Failed
    } else {
        TaskStatus::Succeeded
    };
    let suspended = request.error.is_none()
        && request
            .result
            .as_ref()
            .and_then(|result| result.get("suspended"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
    task.result = request.result;
    task.error = request.error;
    task.metrics = request.metrics;
    task.finished_at_ms = Some(now_ms());
    if suspended
        && let Some(volume) = task.volume.clone()
        && let Some(volume) = cluster.volumes.get_mut(&volume)
    {
        volume.suspended = true;
    }
    cluster.release(id, request.keep_idle);
    let scheduled = cluster.schedule_queued();
    let task = cluster.tasks[&id].clone();
    cluster.tasks.remove(&id);
    save(&app, &cluster).await?;
    drop(cluster);
    app.database
        .save_tasks(&scheduled)
        .map_err(internal_error)?;
    app.database.complete_task(&task).map_err(internal_error)?;
    app.tasks.notify_waiters();
    app.work.notify_waiters();
    Ok(StatusCode::NO_CONTENT)
}

// --- Volumes ---------------------------------------------------------------------------

const MIN_VOLUME_MIB: u32 = 64;
const MAX_VOLUME_MIB: u32 = 4 * 1024 * 1024;

#[derive(Deserialize)]
struct CreateVolume {
    name: String,
    size_mib: u32,
}

async fn list_volumes(State(app): State<App>) -> Json<Vec<Volume>> {
    let mut volumes = app
        .cluster
        .read()
        .await
        .volumes
        .values()
        .cloned()
        .collect::<Vec<_>>();
    volumes.sort_by(|left, right| left.name.cmp(&right.name));
    Json(volumes)
}

async fn get_volume(
    State(app): State<App>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<Json<Volume>> {
    app.cluster
        .read()
        .await
        .volumes
        .get(&name)
        .cloned()
        .map(Json)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "volume not found"))
}

/// Volumes are created empty; the first node that runs a task with one formats it.
async fn create_volume(
    State(app): State<App>,
    caller: Option<Extension<Caller>>,
    Json(request): Json<CreateVolume>,
) -> ApiResult<(StatusCode, Json<Volume>)> {
    if !valid_disk_key(&request.name) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "volume names may only contain letters, digits, '-' and '_'",
        ));
    }
    if !(MIN_VOLUME_MIB..=MAX_VOLUME_MIB).contains(&request.size_mib) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            format!("volume size must be {MIN_VOLUME_MIB}-{MAX_VOLUME_MIB} MiB"),
        ));
    }
    let mut cluster = app.cluster.write().await;
    if cluster.volumes.contains_key(&request.name) {
        return Err(error(StatusCode::CONFLICT, "volume already exists"));
    }
    let volume = Volume {
        name: request.name,
        size_mib: request.size_mib,
        owner: owner_of(&caller),
        node: None,
        suspended: false,
        migration: None,
        migration_failed_at_ms: None,
        migration_error: None,
        created_at_ms: now_ms(),
    };
    cluster.volumes.insert(volume.name.clone(), volume.clone());
    save(&app, &cluster).await?;
    Ok((StatusCode::CREATED, Json(volume)))
}

/// Forget a volume; its node deletes the files on its next heartbeat.
async fn delete_volume(
    State(app): State<App>,
    caller: Option<Extension<Caller>>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<StatusCode> {
    let mut cluster = app.cluster.write().await;
    let volume = cluster
        .volumes
        .get(&name)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "volume not found"))?;
    if volume.owner != owner_of(&caller) {
        return Err(error(
            StatusCode::FORBIDDEN,
            "volume belongs to another owner",
        ));
    }
    if cluster.tasks.values().any(|task| {
        task.volume.as_deref() == Some(name.as_str())
            && matches!(
                task.status,
                TaskStatus::Queued | TaskStatus::Assigned | TaskStatus::Running
            )
    }) {
        return Err(error(StatusCode::CONFLICT, "volume has active tasks"));
    }
    cluster.volumes.remove(&name);
    save(&app, &cluster).await?;
    drop(cluster);
    app.transfers.remove(&name);
    Ok(StatusCode::NO_CONTENT)
}

/// Volume copies stream from the old node to the new one through the controller,
/// without touching the controller's disk.
#[derive(Default)]
struct Transfers(std::sync::Mutex<HashMap<String, Transfer>>);

struct Transfer {
    started_at_ms: u64,
    sender: Option<tokio::sync::mpsc::Sender<std::io::Result<Bytes>>>,
    receiver: Option<tokio::sync::mpsc::Receiver<std::io::Result<Bytes>>>,
}

impl Transfers {
    fn with<T>(&self, name: &str, started_at_ms: u64, take: impl FnOnce(&mut Transfer) -> T) -> T {
        let mut transfers = self.0.lock().expect("transfers lock poisoned");
        let transfer = transfers
            .entry(name.to_owned())
            .or_insert_with(|| Transfer::new(started_at_ms));
        if transfer.started_at_ms != started_at_ms {
            *transfer = Transfer::new(started_at_ms);
        }
        take(transfer)
    }

    fn remove(&self, name: &str) {
        self.0.lock().expect("transfers lock poisoned").remove(name);
    }
}

impl Transfer {
    fn new(started_at_ms: u64) -> Self {
        let (sender, receiver) = tokio::sync::mpsc::channel(16);
        Self {
            started_at_ms,
            sender: Some(sender),
            receiver: Some(receiver),
        }
    }
}

/// How long one side of a volume copy waits for the other.
const TRANSFER_STALL_SECS: u64 = 300;

/// Which side of the volume's current move this node is.
async fn migration_side(
    app: &App,
    headers: &HeaderMap,
    name: &str,
) -> ApiResult<(Uuid, crate::cluster::VolumeMigration)> {
    let node = authenticated_node(app, headers).await?;
    let cluster = app.cluster.read().await;
    let migration = cluster
        .volumes
        .get(name)
        .and_then(|volume| volume.migration.clone())
        .ok_or_else(|| error(StatusCode::CONFLICT, "volume is not moving"))?;
    if migration.from != node && migration.to != node {
        return Err(error(
            StatusCode::FORBIDDEN,
            "node is not part of this volume's move",
        ));
    }
    Ok((node, migration))
}

async fn send_volume(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(name): AxumPath<String>,
    body: Body,
) -> ApiResult<StatusCode> {
    let (node, migration) = migration_side(&app, &headers, &name).await?;
    if node != migration.from {
        return Err(error(StatusCode::FORBIDDEN, "only the old node sends"));
    }
    let sender = app
        .transfers
        .with(&name, migration.started_at_ms, |transfer| {
            transfer.sender.take()
        })
        .ok_or_else(|| error(StatusCode::CONFLICT, "volume is already being sent"))?;
    let mut stream = body.into_data_stream();
    let stall = std::time::Duration::from_secs(TRANSFER_STALL_SECS);
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(std::io::Error::other);
        let failed = chunk.is_err();
        match tokio::time::timeout(stall, sender.send(chunk)).await {
            Ok(Ok(())) if !failed => {}
            Ok(Ok(())) => return Err(error(StatusCode::BAD_REQUEST, "upload failed")),
            Ok(Err(_)) => {
                return Err(error(
                    StatusCode::BAD_GATEWAY,
                    "the new node stopped receiving",
                ));
            }
            Err(_) => {
                return Err(error(
                    StatusCode::GATEWAY_TIMEOUT,
                    "the new node did not receive",
                ));
            }
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn receive_volume(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<Response> {
    let (node, migration) = migration_side(&app, &headers, &name).await?;
    if node != migration.to {
        return Err(error(StatusCode::FORBIDDEN, "only the new node receives"));
    }
    let receiver = app
        .transfers
        .with(&name, migration.started_at_ms, |transfer| {
            transfer.receiver.take()
        })
        .ok_or_else(|| error(StatusCode::CONFLICT, "volume is already being received"))?;
    let stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|chunk| (chunk, receiver))
    });
    Ok(Body::from_stream(stream).into_response())
}

async fn volume_moved(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<StatusCode> {
    let node = authenticated_node(&app, &headers).await?;
    let mut cluster = app.cluster.write().await;
    if !cluster.finish_migration(&name, node) {
        return Err(error(
            StatusCode::CONFLICT,
            "volume is not moving to this node",
        ));
    }
    tracing::info!(volume = %name, %node, "volume moved");
    let scheduled = cluster.schedule_queued();
    save(&app, &cluster).await?;
    drop(cluster);
    app.transfers.remove(&name);
    app.database
        .save_tasks(&scheduled)
        .map_err(internal_error)?;
    app.work.notify_waiters();
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct MoveFailed {
    error: String,
}

async fn volume_move_failed(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(name): AxumPath<String>,
    Json(request): Json<MoveFailed>,
) -> ApiResult<StatusCode> {
    let node = authenticated_node(&app, &headers).await?;
    let mut cluster = app.cluster.write().await;
    if !cluster.fail_migration(&name, node, request.error.clone()) {
        return Ok(StatusCode::NO_CONTENT);
    }
    tracing::warn!(volume = %name, %node, error = %request.error, "volume move failed");
    let scheduled = cluster.schedule_queued();
    save(&app, &cluster).await?;
    drop(cluster);
    app.transfers.remove(&name);
    app.database
        .save_tasks(&scheduled)
        .map_err(internal_error)?;
    app.work.notify_waiters();
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    async fn app() -> App {
        let data_dir = std::env::temp_dir().join(format!("scraperack-test-{}", Uuid::new_v4()));
        fs::create_dir_all(&data_dir).await.unwrap();
        let database = Database::open(&data_dir.join("scraperack.db")).unwrap();
        let secrets = SecretCipher::load(&data_dir.join("task-secrets.key")).unwrap();
        App {
            cluster: Arc::new(RwLock::new(Cluster::default())),
            database,
            secrets,
            controller_id: Uuid::new_v4(),
            plugins: Arc::new(Plugins::new(data_dir.join("plugins"), true)),
            data_dir,
            tasks: Arc::new(Notify::new()),
            work: Arc::new(Notify::new()),
            imports: Arc::default(),
            transfers: Arc::default(),
            mirrors: Arc::default(),
        }
    }

    async fn status(router: &Router, method: &str, path: &str, token: Option<&str>) -> StatusCode {
        use tower::ServiceExt;
        let mut request = axum::http::Request::builder().method(method).uri(path);
        if let Some(token) = token {
            request = request.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn providers_use_existing_mirrors_and_nodes_wait_for_them() {
        let app = app().await;
        let set = |mirror: Option<&str>| {
            update_provider(
                State(app.clone()),
                AxumPath("scaleway".to_owned()),
                Json(Provider {
                    priority: 100,
                    mirror: mirror.map(str::to_owned),
                }),
            )
        };
        assert_eq!(
            set(Some("missing")).await.unwrap_err().0,
            StatusCode::UNPROCESSABLE_ENTITY
        );
        let node = Uuid::new_v4();
        {
            let mut cluster = app.cluster.write().await;
            cluster.mirrors.insert(
                "scraperack-waw".into(),
                crate::cluster::Mirror {
                    id: Uuid::new_v4(),
                    kind: crate::cluster::MirrorKind::Scaleway,
                    region: "pl-waw".into(),
                    access_key: "SCWEXAMPLE".into(),
                    secret_key: String::new(),
                    created_at_ms: 0,
                },
            );
            let mut cloud = crate::cluster::test_node(node);
            cloud.provider = "scaleway".into();
            cluster.nodes.insert(node, cloud);
        }
        assert_eq!(
            source(
                &app,
                &node_mirror(&*app.cluster.read().await, node),
                "images/a".into()
            ),
            ArtifactSource::Controller
        );
        let _ = set(Some("scraperack-waw")).await.unwrap();
        let mirror = node_mirror(&*app.cluster.read().await, node);
        assert_eq!(mirror.as_deref(), Some("scraperack-waw"));
        assert_eq!(
            source(&app, &mirror, "images/a".into()),
            ArtifactSource::Waiting {
                mirror: "scraperack-waw".into()
            }
        );
        assert_eq!(
            crate::mirrors::delete_mirror(State(app.clone()), AxumPath("scraperack-waw".into()))
                .await
                .unwrap_err()
                .0,
            StatusCode::CONFLICT
        );
    }

    #[tokio::test]
    async fn timezone_defaults_to_utc_and_rejects_unknown_names() {
        let app = app().await;
        assert_eq!(
            get_timezone(State(app.clone())).await.unwrap().0.timezone,
            "UTC"
        );
        let set = |timezone: &str| {
            update_timezone(
                State(app.clone()),
                Json(TimezoneSetting {
                    timezone: timezone.to_owned(),
                }),
            )
        };
        assert!(set("Mars/Olympus").await.is_err());
        assert_eq!(
            set("Europe/Sofia").await.unwrap().0.timezone,
            "Europe/Sofia"
        );
        assert_eq!(
            get_timezone(State(app)).await.unwrap().0.timezone,
            "Europe/Sofia"
        );
    }

    #[tokio::test]
    async fn public_listener_requires_a_key_with_the_right_scope() {
        let app = app().await;
        let public = public_router(app.clone(), router(app.clone()));
        assert_eq!(
            status(&public, "GET", "/health", None).await,
            StatusCode::OK
        );
        assert_eq!(
            status(&public, "GET", "/v1/pools", None).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            status(&public, "GET", "/v1/pools", Some("sr_wrong")).await,
            StatusCode::UNAUTHORIZED
        );

        let created = keys::create_key(
            State(app.clone()),
            Json(serde_json::from_value(json!({"name": "ci", "scopes": ["core"]})).unwrap()),
        )
        .await
        .unwrap()
        .0;
        let key = serde_json::to_value(&created).unwrap()["key"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(
            !app.cluster
                .read()
                .await
                .api_keys
                .values()
                .any(|stored| stored.key_hash == key)
        );
        assert_eq!(
            status(&public, "GET", "/v1/pools", Some(&key)).await,
            StatusCode::OK
        );
        assert_eq!(
            status(&public, "GET", "/plugins/proxies/api/stats", Some(&key)).await,
            StatusCode::FORBIDDEN
        );
        // Key management exists only on the admin listener.
        assert_eq!(
            status(&public, "GET", "/v1/keys", Some(&key)).await,
            StatusCode::NOT_FOUND
        );
        let admin = router(app.clone()).merge(admin_router(app.clone()));
        assert_eq!(
            status(&admin, "GET", "/v1/keys", None).await,
            StatusCode::OK
        );
        assert_eq!(
            status(&admin, "GET", "/v1/pools", None).await,
            StatusCode::OK
        );

        let id = app
            .cluster
            .read()
            .await
            .api_keys
            .keys()
            .next()
            .copied()
            .unwrap();
        app.cluster
            .write()
            .await
            .api_keys
            .get_mut(&id)
            .unwrap()
            .enabled = false;
        assert_eq!(
            status(&public, "GET", "/v1/pools", Some(&key)).await,
            StatusCode::UNAUTHORIZED
        );

        // Nodes sync through /internal with their own credential, never through /v1.
        app.cluster
            .write()
            .await
            .node_credentials
            .insert(Uuid::new_v4(), secret_hash("node-secret"));
        assert_eq!(
            status(&public, "GET", "/internal/pools", Some("node-secret")).await,
            StatusCode::OK
        );
        assert_eq!(
            status(&public, "GET", "/internal/pools", None).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            status(&public, "GET", "/v1/pools", Some("node-secret")).await,
            StatusCode::UNAUTHORIZED
        );
    }

    fn pool(name: &str, image: Uuid) -> Pool {
        Pool {
            name: name.into(),
            image,
            cpu_millis: 250,
            memory_mib: 256,
            disk_mib: 1024,
            timeout_secs: 60,
            idle_timeout_secs: 30,
            reuse: true,
            ..Default::default()
        }
    }

    async fn with_image(app: &App) -> Uuid {
        let image = Uuid::new_v4();
        app.cluster.write().await.images.insert(
            image,
            Image {
                id: image,
                name: "base".into(),
                sha256: String::new(),
                size: 0,
                compatible: true,
                executor: None,
                kind: ImageKind::MicroVm,
                docker_source: None,
            },
        );
        image
    }

    #[tokio::test]
    async fn plugins_own_their_pools() {
        let app = app().await;
        let image = with_image(&app).await;
        let plugin = Some(Extension(Caller("python".into())));
        let (_, Json(created)) =
            create_pool(State(app.clone()), plugin.clone(), Json(pool("p", image)))
                .await
                .unwrap();
        assert_eq!(created.managed_by.as_deref(), Some("plugin:python"));
        let denied = delete_pool(State(app.clone()), None, AxumPath("p".into()))
            .await
            .unwrap_err();
        assert_eq!(denied.0, StatusCode::FORBIDDEN);
        let other = Some(Extension(Caller("browser".into())));
        let denied = restart_pool(State(app.clone()), other, AxumPath("p".into()))
            .await
            .unwrap_err();
        assert_eq!(denied.0, StatusCode::FORBIDDEN);

        let mut changed = pool("p", image);
        changed.warm_instances = 2;
        let Json(updated) = update_pool(
            State(app.clone()),
            plugin.clone(),
            AxumPath("p".into()),
            Json(changed.clone()),
        )
        .await
        .unwrap();
        assert_eq!(updated.revision, 0, "warm count alone keeps VMs");
        changed.memory_mib = 512;
        let Json(updated) = update_pool(
            State(app.clone()),
            plugin.clone(),
            AxumPath("p".into()),
            Json(changed),
        )
        .await
        .unwrap();
        assert_eq!(updated.revision, 1, "memory change recycles VMs");
        assert_eq!(updated.managed_by.as_deref(), Some("plugin:python"));
        delete_pool(State(app.clone()), plugin, AxumPath("p".into()))
            .await
            .unwrap();
        fs::remove_dir_all(app.data_dir).await.unwrap();
    }

    #[tokio::test]
    async fn tasks_resolve_pool_aliases_and_require_an_executor() {
        let app = app().await;
        let image = with_image(&app).await;
        let mut vm_pool = pool("browsers", image);
        vm_pool.aliases = vec!["chrome".into()];
        let mut runner = pool("runner", image);
        runner.executor = vec!["/bin/executor".into()];
        runner.aliases = vec!["jobs".into()];
        runner.managed_by = Some("plugin:python".into());
        {
            let mut cluster = app.cluster.write().await;
            cluster.pools.insert(vm_pool.name.clone(), vm_pool);
            cluster.pools.insert(runner.name.clone(), runner);
        }
        let request = |target: &str| CreateTask {
            pool: target.into(),
            payload: json!({"encoding": "json", "data": 1}),
            variables: HashMap::new(),
            secrets: HashMap::new(),
            queue: true,
            volume: None,
        };
        let (_, Json(task)) = create_task(State(app.clone()), None, Json(request("jobs")))
            .await
            .unwrap();
        assert_eq!(task.pool, "runner");
        assert_eq!(task.owner.as_deref(), Some("plugin:python"));
        let Json(owned) = list_tasks(
            State(app.clone()),
            Query(ListTasks {
                limit: None,
                pool: None,
                owner: Some("plugin:python".into()),
                ids: None,
            }),
        )
        .await
        .unwrap();
        assert_eq!(owned.len(), 1);
        let rejected = create_task(State(app.clone()), None, Json(request("chrome")))
            .await
            .unwrap_err();
        assert_eq!(rejected.0, StatusCode::BAD_REQUEST);
        let unknown = create_task(State(app.clone()), None, Json(request("missing")))
            .await
            .unwrap_err();
        assert_eq!(unknown.0, StatusCode::BAD_REQUEST);
        fs::remove_dir_all(app.data_dir).await.unwrap();
    }

    #[tokio::test]
    async fn stores_working_directories_by_verified_hash() {
        let app = app().await;
        fs::create_dir(app.data_dir.join("working-dirs"))
            .await
            .unwrap();
        let body = Bytes::from_static(b"project archive");
        let digest = hex::encode(Sha256::digest(&body));
        assert_eq!(
            upload_working_dir(State(app.clone()), AxumPath(digest.clone()), body.clone(),)
                .await
                .unwrap(),
            StatusCode::CREATED
        );
        assert_eq!(
            working_dir_exists(State(app.clone()), AxumPath(digest))
                .await
                .unwrap(),
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            upload_working_dir(State(app), AxumPath("0".repeat(64)), body,)
                .await
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn join_tokens_are_single_use_and_create_authenticated_nodes() {
        let app = app().await;
        let token = create_join_token(State(app.clone())).await.unwrap().0;
        let plaintext = token.token.unwrap();
        assert!(
            !app.cluster
                .read()
                .await
                .join_tokens
                .values()
                .any(|token| token.token_hash == plaintext)
        );

        let credentials = join_cluster(
            State(app.clone()),
            Json(JoinRequest {
                token: plaintext.clone(),
            }),
        )
        .await
        .unwrap()
        .0;
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", credentials.credential)).unwrap(),
        );
        assert_eq!(
            authenticated_node(&app, &headers).await.unwrap(),
            credentials.node_id
        );
        delete_node(State(app.clone()), AxumPath(credentials.node_id))
            .await
            .unwrap();
        assert_eq!(
            authenticated_node(&app, &headers).await.unwrap_err().0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            join_cluster(State(app.clone()), Json(JoinRequest { token: plaintext }))
                .await
                .unwrap_err()
                .0,
            StatusCode::UNAUTHORIZED
        );
        fs::remove_dir_all(app.data_dir).await.unwrap();
    }

    #[tokio::test]
    async fn tasks_a_node_no_longer_reports_fail() {
        let app = app().await;
        let image = with_image(&app).await;
        let token = create_join_token(State(app.clone())).await.unwrap().0;
        let credentials = join_cluster(
            State(app.clone()),
            Json(JoinRequest {
                token: token.token.unwrap(),
            }),
        )
        .await
        .unwrap()
        .0;
        let node = credentials.node_id;
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", credentials.credential)).unwrap(),
        );
        let report = |tasks: Vec<Uuid>| RegisterNode {
            id: Some(node),
            name: "node".into(),
            provider: "on-prem".into(),
            images: HashSet::from([image]),
            disks: HashSet::new(),
            cpu_millis: 4000,
            memory_mib: 4096,
            host_memory: None,
            host_usage: None,
            pool_errors: HashMap::new(),
            vm_start_concurrency: None,
            address: None,
            reset_idle: false,
            vms: Vec::new(),
            tasks: Some(tasks),
        };
        let _ = register_node(
            State(app.clone()),
            headers.clone(),
            Json(report(Vec::new())),
        )
        .await
        .unwrap();
        let mut runner = pool("runner", image);
        runner.executor = vec!["/bin/executor".into()];
        let task = |started_ms_ago: u64| Task {
            id: Uuid::new_v4(),
            pool: "runner".into(),
            owner: None,
            node: Some(node),
            status: TaskStatus::Running,
            payload: json!({"encoding": "json", "data": 1}),
            variables: HashMap::new(),
            result: None,
            error: None,
            created_at_ms: now_ms() - started_ms_ago,
            started_at_ms: Some(now_ms() - started_ms_ago),
            finished_at_ms: None,
            metrics: None,
            volume: None,
            stop: None,
        };
        let (lost, fresh, working) = (task(60_000), task(1_000), task(60_000));
        {
            let mut cluster = app.cluster.write().await;
            cluster.pools.insert(runner.name.clone(), runner);
            for task in [&lost, &fresh, &working] {
                cluster.tasks.insert(task.id, task.clone());
            }
        }
        app.database
            .save_tasks(&[lost.clone(), fresh.clone(), working.clone()])
            .unwrap();
        let _ = register_node(State(app.clone()), headers, Json(report(vec![working.id])))
            .await
            .unwrap();
        let cluster = app.cluster.read().await;
        assert!(!cluster.tasks.contains_key(&lost.id));
        assert_eq!(cluster.tasks[&fresh.id].status, TaskStatus::Running);
        assert_eq!(cluster.tasks[&working.id].status, TaskStatus::Running);
        drop(cluster);
        let Json(result) = get_task_result(State(app.clone()), AxumPath(lost.id))
            .await
            .unwrap();
        assert_eq!(result.status, TaskStatus::Failed);
        assert!(result.error.unwrap().contains("lost the task"));
        fs::remove_dir_all(app.data_dir).await.unwrap();
    }

    #[tokio::test]
    async fn local_enrollment_rejects_remote_clients() {
        let app = app().await;
        let result = local_join(
            ConnectInfo("192.0.2.1:1234".parse().unwrap()),
            State(app.clone()),
            Json(LocalJoinRequest { id: None }),
        )
        .await;
        assert_eq!(result.unwrap_err().0, StatusCode::FORBIDDEN);
        fs::remove_dir_all(app.data_dir).await.unwrap();
    }

    fn import_request(name: &str) -> ImportImage {
        ImportImage {
            name: name.into(),
            reference: "https://registry.invalid/acme/browser:latest".into(),
            username: None,
            password: None,
        }
    }

    #[tokio::test]
    async fn imports_run_in_the_background_and_keep_their_log() {
        let app = app().await;
        let (StatusCode::ACCEPTED, Json(job)) =
            create_import(State(app.clone()), Json(import_request("browser")))
                .await
                .unwrap()
        else {
            panic!("import should be accepted");
        };
        assert_eq!(job.reference, "registry.invalid/acme/browser:latest");
        let taken = create_import(State(app.clone()), Json(import_request("browser")))
            .await
            .unwrap_err();
        assert!(
            taken.0 == StatusCode::CONFLICT
                || app.imports.jobs.lock().unwrap()[&job.id].job.status != ImportStatus::Running,
            "a running import reserves its name"
        );
        let finished = loop {
            let Json(current) = get_import(State(app.clone()), AxumPath(job.id))
                .await
                .unwrap();
            if current.status != ImportStatus::Running {
                break current;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        assert_eq!(finished.status, ImportStatus::Failed);
        assert!(finished.error.is_some());
        assert!(finished.log.contains("Import failed"));
        assert!(
            !app.cluster
                .read()
                .await
                .images
                .contains_key(&finished.image)
        );
        let Json(listed) = list_imports(State(app.clone())).await;
        assert_eq!(listed.len(), 1);
        assert!(listed[0].log.is_empty(), "lists leave the log out");
        delete_import(State(app.clone()), AxumPath(job.id))
            .await
            .unwrap();
        assert!(list_imports(State(app.clone())).await.0.is_empty());
        fs::remove_dir_all(app.data_dir).await.unwrap();
    }
}
