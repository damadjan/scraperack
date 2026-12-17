//! Mirrors: buckets that hold a copy of every image and disk, kept in sync by the
//! controller, so nodes far from it download from a nearby bucket instead.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::Json;
use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::api::{ApiResult, App, error, internal_error, save};
use crate::cluster::{ArtifactSource, Cluster, Mirror, MirrorKind, now_ms};
use crate::s3::Bucket;

/// Scaleway Object Storage regions.
pub const SCALEWAY_REGIONS: [&str; 3] = ["fr-par", "nl-ams", "pl-waw"];
/// How long a node's download link stays valid.
const LINK_SECONDS: u64 = 6 * 60 * 60;
/// How often a mirror is checked against the controller when nothing changes.
const CHECK_EVERY: Duration = Duration::from_secs(60);

/// What a mirror's sync loop knows, shared with the API.
#[derive(Default)]
pub struct Mirrors {
    state: Mutex<HashMap<String, Runtime>>,
    /// Wakes the sync loops, for example when an image or disk is added.
    pub changed: Notify,
}

#[derive(Default)]
struct Runtime {
    bucket: Option<Bucket>,
    /// Object keys the bucket holds that match a wanted artifact.
    present: HashSet<String>,
    artifacts: usize,
    bytes: u64,
    present_bytes: u64,
    current: Option<Upload>,
    error: Option<String>,
    checked_at_ms: Option<u64>,
    task: Option<tokio::task::AbortHandle>,
}

struct Upload {
    name: String,
    size: u64,
    sent: Arc<AtomicU64>,
    started: Instant,
}

#[derive(Debug, Clone, Serialize)]
pub struct MirrorStatus {
    /// `starting`, `uploading`, `in_sync`, or `error`.
    pub state: &'static str,
    pub artifacts: usize,
    pub uploaded: usize,
    pub bytes: u64,
    pub uploaded_bytes: u64,
    /// The artifact being uploaded, its progress and speed.
    pub current: Option<String>,
    pub current_bytes: Option<u64>,
    pub current_sent_bytes: Option<u64>,
    pub bytes_per_second: Option<u64>,
    pub error: Option<String>,
    pub checked_at_ms: Option<u64>,
}

/// One image or disk the mirror should hold.
struct Wanted {
    key: String,
    name: String,
    path: PathBuf,
    sha256: String,
    size: u64,
}

pub fn image_key(sha256: &str) -> String {
    format!("images/{sha256}")
}

pub fn disk_key(sha256: &str) -> String {
    format!("disks/{sha256}")
}

impl Mirrors {
    pub fn status(&self, name: &str) -> MirrorStatus {
        let state = self.state.lock().expect("mirrors lock poisoned");
        let Some(runtime) = state.get(name) else {
            return MirrorStatus {
                state: "starting",
                artifacts: 0,
                uploaded: 0,
                bytes: 0,
                uploaded_bytes: 0,
                current: None,
                current_bytes: None,
                current_sent_bytes: None,
                bytes_per_second: None,
                error: None,
                checked_at_ms: None,
            };
        };
        let sent = runtime
            .current
            .as_ref()
            .map(|upload| upload.sent.load(Ordering::Relaxed).min(upload.size));
        let speed = runtime.current.as_ref().and_then(|upload| {
            let seconds = upload.started.elapsed().as_secs_f64();
            (seconds >= 5.0).then(|| (upload.sent.load(Ordering::Relaxed) as f64 / seconds) as u64)
        });
        let state = if runtime.checked_at_ms.is_none() && runtime.error.is_none() {
            "starting"
        } else if runtime.present.len() == runtime.artifacts && runtime.checked_at_ms.is_some() {
            "in_sync"
        } else if runtime.current.is_some() {
            "uploading"
        } else if runtime.error.is_some() {
            "error"
        } else {
            "uploading"
        };
        MirrorStatus {
            state,
            artifacts: runtime.artifacts,
            uploaded: runtime.present.len(),
            bytes: runtime.bytes,
            uploaded_bytes: runtime.present_bytes + sent.unwrap_or(0),
            current: runtime.current.as_ref().map(|upload| upload.name.clone()),
            current_bytes: runtime.current.as_ref().map(|upload| upload.size),
            current_sent_bytes: sent,
            bytes_per_second: speed,
            error: runtime.error.clone(),
            checked_at_ms: runtime.checked_at_ms,
        }
    }

    /// Where a node of a provider with this mirror gets the object.
    pub fn source(&self, mirror: &str, key: &str) -> ArtifactSource {
        let state = self.state.lock().expect("mirrors lock poisoned");
        match state.get(mirror) {
            Some(Runtime {
                bucket: Some(bucket),
                present,
                ..
            }) if present.contains(key) => ArtifactSource::Mirror {
                url: bucket.presigned_get(key, LINK_SECONDS),
            },
            _ => ArtifactSource::Waiting {
                mirror: mirror.to_owned(),
            },
        }
    }

    fn update(&self, name: &str, change: impl FnOnce(&mut Runtime)) {
        let mut state = self.state.lock().expect("mirrors lock poisoned");
        change(state.entry(name.to_owned()).or_default());
    }

    fn stop(&self, name: &str) {
        if let Some(runtime) = self
            .state
            .lock()
            .expect("mirrors lock poisoned")
            .remove(name)
            && let Some(task) = runtime.task
        {
            task.abort();
        }
    }
}

fn client() -> Client {
    Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .build()
        .expect("HTTP client")
}

fn bucket(app: &App, name: &str, mirror: &Mirror) -> Result<Bucket> {
    let encrypted = STANDARD
        .decode(&mirror.secret_key)
        .context("stored secret key is not base64")?;
    let secret = app.secrets.decrypt(mirror.id, &encrypted)?;
    let secret = secret
        .get("secret_key")
        .context("stored secret key is missing")?;
    Ok(match mirror.kind {
        MirrorKind::Scaleway => Bucket::scaleway(name, &mirror.region, &mirror.access_key, secret),
    })
}

/// Every image and disk, those the busiest pools need first.
fn wanted(cluster: &Cluster, data_dir: &std::path::Path) -> Vec<Wanted> {
    let mut wanted = Vec::<Wanted>::new();
    let mut add = |item: Wanted| {
        if !wanted.iter().any(|known| known.key == item.key) {
            wanted.push(item);
        }
    };
    let image = |id: &Uuid| {
        cluster.images.get(id).map(|image| Wanted {
            key: image_key(&image.sha256),
            name: format!("image {}", image.name),
            path: data_dir.join("images").join(image.id.to_string()),
            sha256: image.sha256.clone(),
            size: image.size,
        })
    };
    let disk = |key: &str| {
        cluster.disks.get(key).map(|disk| Wanted {
            key: disk_key(&disk.sha256),
            name: format!("disk {}", disk.key),
            path: data_dir.join("disks").join(&disk.key),
            sha256: disk.sha256.clone(),
            size: disk.size,
        })
    };
    for pool in cluster.pools_by_demand() {
        if let Some(item) = image(&pool.image) {
            add(item);
        }
        for pool_disk in &pool.disks {
            if let Some(item) = disk(&pool_disk.key) {
                add(item);
            }
        }
    }
    let mut images = cluster.images.keys().collect::<Vec<_>>();
    images.sort();
    for id in images {
        if let Some(item) = image(id) {
            add(item);
        }
    }
    let mut disks = cluster.disks.keys().collect::<Vec<_>>();
    disks.sort();
    for key in disks {
        if let Some(item) = disk(key) {
            add(item);
        }
    }
    wanted
}

/// Starts a sync loop for every mirror; called once when the controller starts.
pub fn start_all(app: &App, cluster: &Cluster) {
    for name in cluster.mirrors.keys() {
        start(app, name);
    }
}

fn start(app: &App, name: &str) {
    let task = tokio::spawn(sync_loop(app.clone(), name.to_owned()));
    app.mirrors
        .update(name, |runtime| runtime.task = Some(task.abort_handle()));
}

async fn sync_loop(app: App, name: String) {
    let client = client();
    loop {
        let snapshot = {
            let cluster = app.cluster.read().await;
            cluster
                .mirrors
                .get(&name)
                .cloned()
                .map(|mirror| (mirror, wanted(&cluster, &app.data_dir)))
        };
        let Some((mirror, wanted)) = snapshot else {
            return;
        };
        let result = match bucket(&app, &name, &mirror) {
            Ok(bucket) => sync_once(&app, &client, &name, bucket, wanted).await,
            Err(error) => Err(error),
        };
        app.mirrors.update(&name, |runtime| {
            runtime.current = None;
            runtime.error = result.err().map(|error| format!("{error:#}"));
        });
        tokio::select! {
            _ = app.mirrors.changed.notified() => {}
            _ = tokio::time::sleep(CHECK_EVERY) => {}
        }
    }
}

/// Makes the bucket hold exactly the wanted artifacts.
async fn sync_once(
    app: &App,
    client: &Client,
    name: &str,
    bucket: Bucket,
    wanted: Vec<Wanted>,
) -> Result<()> {
    let listed = bucket
        .list(client)
        .await?
        .into_iter()
        .map(|object| (object.key, object.size))
        .collect::<HashMap<_, _>>();
    let keys = wanted
        .iter()
        .map(|item| item.key.as_str())
        .collect::<HashSet<_>>();
    for key in listed.keys() {
        if !keys.contains(key.as_str()) {
            bucket.delete_object(client, key).await?;
        }
    }
    let mut present = HashSet::new();
    let mut present_bytes = 0;
    for item in &wanted {
        if listed.get(&item.key) == Some(&item.size) {
            present.insert(item.key.clone());
            present_bytes += item.size;
        }
    }
    app.mirrors.update(name, |runtime| {
        runtime.bucket = Some(bucket.clone());
        runtime.present = present.clone();
        runtime.present_bytes = present_bytes;
        runtime.artifacts = wanted.len();
        runtime.bytes = wanted.iter().map(|item| item.size).sum();
        runtime.checked_at_ms = Some(now_ms());
    });
    for item in wanted.iter().filter(|item| !present.contains(&item.key)) {
        let sent = Arc::new(AtomicU64::new(0));
        app.mirrors.update(name, |runtime| {
            runtime.current = Some(Upload {
                name: item.name.clone(),
                size: item.size,
                sent: sent.clone(),
                started: Instant::now(),
            });
        });
        tracing::info!(
            mirror = name,
            artifact = item.name,
            bytes = item.size,
            "uploading to mirror"
        );
        bucket
            .put_file(client, &item.key, &item.path, &item.sha256, sent)
            .await
            .with_context(|| format!("uploading {}", item.name))?;
        app.mirrors.update(name, |runtime| {
            runtime.present.insert(item.key.clone());
            runtime.present_bytes += item.size;
            runtime.current = None;
        });
    }
    Ok(())
}

#[derive(Serialize)]
pub struct MirrorView {
    name: String,
    kind: MirrorKind,
    region: String,
    access_key: String,
    created_at_ms: u64,
    /// Providers whose nodes download from this mirror.
    providers: Vec<String>,
    status: MirrorStatus,
}

fn view(app: &App, cluster: &Cluster, name: &str, mirror: &Mirror) -> MirrorView {
    let mut providers = cluster
        .providers
        .iter()
        .filter(|(_, provider)| provider.mirror.as_deref() == Some(name))
        .map(|(provider, _)| provider.clone())
        .collect::<Vec<_>>();
    providers.sort();
    MirrorView {
        name: name.to_owned(),
        kind: mirror.kind,
        region: mirror.region.clone(),
        access_key: mirror.access_key.clone(),
        created_at_ms: mirror.created_at_ms,
        providers,
        status: app.mirrors.status(name),
    }
}

pub async fn list_mirrors(State(app): State<App>) -> Json<Vec<MirrorView>> {
    let cluster = app.cluster.read().await;
    let mut names = cluster.mirrors.keys().collect::<Vec<_>>();
    names.sort();
    Json(
        names
            .into_iter()
            .map(|name| view(&app, &cluster, name, &cluster.mirrors[name]))
            .collect(),
    )
}

#[derive(Deserialize)]
pub struct CreateMirror {
    name: String,
    kind: MirrorKind,
    region: String,
    access_key: String,
    secret_key: String,
}

/// Bucket names: 3 to 63 lowercase letters, digits, and dashes, starting and ending
/// with a letter or digit.
fn valid_bucket(name: &str) -> bool {
    (3..=63).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
}

fn check_keys(access_key: &str, secret_key: &str) -> ApiResult<()> {
    if access_key.trim().is_empty() || secret_key.trim().is_empty() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "an access key and a secret key are required",
        ));
    }
    Ok(())
}

fn encrypt_secret(app: &App, id: Uuid, secret_key: &str) -> ApiResult<String> {
    let secret = HashMap::from([("secret_key".to_owned(), secret_key.trim().to_owned())]);
    Ok(STANDARD.encode(app.secrets.encrypt(id, &secret).map_err(internal_error)?))
}

/// Creates the bucket and starts filling it.
pub async fn create_mirror(
    State(app): State<App>,
    Json(request): Json<CreateMirror>,
) -> ApiResult<(StatusCode, Json<MirrorView>)> {
    if !valid_bucket(&request.name) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "mirror names are bucket names: 3 to 63 lowercase letters, digits, and dashes",
        ));
    }
    match request.kind {
        MirrorKind::Scaleway if !SCALEWAY_REGIONS.contains(&request.region.as_str()) => {
            return Err(error(
                StatusCode::BAD_REQUEST,
                format!("region must be one of {}", SCALEWAY_REGIONS.join(", ")),
            ));
        }
        MirrorKind::Scaleway => {}
    }
    check_keys(&request.access_key, &request.secret_key)?;
    if app.cluster.read().await.mirrors.contains_key(&request.name) {
        return Err(error(
            StatusCode::CONFLICT,
            "a mirror with this name exists",
        ));
    }
    let bucket = Bucket::scaleway(
        &request.name,
        &request.region,
        request.access_key.trim(),
        request.secret_key.trim(),
    );
    bucket
        .create(&client())
        .await
        .map_err(|cause| error(StatusCode::BAD_GATEWAY, format!("{cause:#}")))?;
    let id = Uuid::new_v4();
    let mirror = Mirror {
        id,
        kind: request.kind,
        region: request.region,
        access_key: request.access_key.trim().to_owned(),
        secret_key: encrypt_secret(&app, id, &request.secret_key)?,
        created_at_ms: now_ms(),
    };
    let mut cluster = app.cluster.write().await;
    if cluster.mirrors.contains_key(&request.name) {
        return Err(error(
            StatusCode::CONFLICT,
            "a mirror with this name exists",
        ));
    }
    cluster.mirrors.insert(request.name.clone(), mirror.clone());
    save(&app, &cluster).await?;
    start(&app, &request.name);
    Ok((
        StatusCode::CREATED,
        Json(view(&app, &cluster, &request.name, &mirror)),
    ))
}

#[derive(Deserialize)]
pub struct UpdateMirror {
    access_key: String,
    secret_key: String,
}

/// Replaces the mirror's keys, after checking that they can read the bucket.
pub async fn update_mirror(
    State(app): State<App>,
    AxumPath(name): AxumPath<String>,
    Json(request): Json<UpdateMirror>,
) -> ApiResult<Json<MirrorView>> {
    check_keys(&request.access_key, &request.secret_key)?;
    let mirror = app
        .cluster
        .read()
        .await
        .mirrors
        .get(&name)
        .cloned()
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "mirror not found"))?;
    Bucket::scaleway(
        &name,
        &mirror.region,
        request.access_key.trim(),
        request.secret_key.trim(),
    )
    .list(&client())
    .await
    .map_err(|cause| error(StatusCode::BAD_GATEWAY, format!("{cause:#}")))?;
    let secret_key = encrypt_secret(&app, mirror.id, &request.secret_key)?;
    let mut cluster = app.cluster.write().await;
    let stored = cluster
        .mirrors
        .get_mut(&name)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "mirror not found"))?;
    stored.access_key = request.access_key.trim().to_owned();
    stored.secret_key = secret_key;
    let mirror = stored.clone();
    save(&app, &cluster).await?;
    app.mirrors.changed.notify_waiters();
    Ok(Json(view(&app, &cluster, &name, &mirror)))
}

/// Empties and deletes the bucket, then forgets the mirror.
pub async fn delete_mirror(
    State(app): State<App>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<StatusCode> {
    let mirror = {
        let cluster = app.cluster.read().await;
        let mirror = cluster
            .mirrors
            .get(&name)
            .cloned()
            .ok_or_else(|| error(StatusCode::NOT_FOUND, "mirror not found"))?;
        let users = cluster
            .providers
            .iter()
            .filter(|(_, provider)| provider.mirror.as_deref() == Some(name.as_str()))
            .map(|(provider, _)| provider.as_str())
            .collect::<Vec<_>>();
        if !users.is_empty() {
            return Err(error(
                StatusCode::CONFLICT,
                format!("providers use this mirror: {}", users.join(", ")),
            ));
        }
        mirror
    };
    app.mirrors.stop(&name);
    let bucket = bucket(&app, &name, &mirror).map_err(internal_error)?;
    let client = client();
    let emptied = async {
        for object in bucket.list(&client).await? {
            bucket.delete_object(&client, &object.key).await?;
        }
        bucket.delete(&client).await
    }
    .await;
    if let Err(cause) = emptied {
        start(&app, &name);
        return Err(error(StatusCode::BAD_GATEWAY, format!("{cause:#}")));
    }
    let mut cluster = app.cluster.write().await;
    cluster.mirrors.remove(&name);
    save(&app, &cluster).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_names_follow_the_rules() {
        assert!(valid_bucket("scraperack-waw"));
        assert!(!valid_bucket("ab"));
        assert!(!valid_bucket("Scraperack"));
        assert!(!valid_bucket("-x-y"));
        assert!(!valid_bucket("a.b.c"));
    }
}
