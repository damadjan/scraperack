//! The few S3 requests a Scaleway Object Storage mirror needs, signed with AWS Signature V4.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail};
use futures_util::StreamExt;
use reqwest::{Body, Client, Method, StatusCode};
use ring::hmac;
use sha2::{Digest, Sha256};

const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[derive(Clone)]
pub struct Bucket {
    pub name: String,
    pub region: String,
    host: String,
    access_key: String,
    secret_key: String,
}

/// An object in a bucket listing.
pub struct Object {
    pub key: String,
    pub size: u64,
}

impl Bucket {
    /// A bucket of Scaleway Object Storage in `region`, such as `pl-waw`.
    pub fn scaleway(name: &str, region: &str, access_key: &str, secret_key: &str) -> Self {
        Self {
            name: name.into(),
            region: region.into(),
            host: format!("{name}.s3.{region}.scw.cloud"),
            access_key: access_key.into(),
            secret_key: secret_key.into(),
        }
    }

    fn url(&self, path: &str, query: &[(&str, String)]) -> String {
        let mut url = format!("https://{}{path}", self.host);
        if !query.is_empty() {
            url.push('?');
            url.push_str(&canonical_query(query));
        }
        url
    }

    /// Creates the bucket; a bucket this account already owns is fine.
    pub async fn create(&self, client: &Client) -> Result<()> {
        let response = self
            .send(
                client,
                Method::PUT,
                "/",
                &[],
                &[],
                EMPTY_SHA256,
                Body::from(""),
            )
            .await?;
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        if status.is_success() || text.contains("BucketAlreadyOwnedByYou") {
            return Ok(());
        }
        if text.contains("BucketAlreadyExists") {
            bail!(
                "the bucket name {} is taken; choose another name",
                self.name
            );
        }
        bail!(
            "creating the bucket failed: {status} {}",
            error_message(&text)
        )
    }

    pub async fn delete(&self, client: &Client) -> Result<()> {
        let response = self
            .send(
                client,
                Method::DELETE,
                "/",
                &[],
                &[],
                EMPTY_SHA256,
                Body::from(""),
            )
            .await?;
        let status = response.status();
        if status.is_success() || status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        let text = response.text().await.unwrap_or_default();
        bail!(
            "deleting the bucket failed: {status} {}",
            error_message(&text)
        )
    }

    /// Every object in the bucket.
    pub async fn list(&self, client: &Client) -> Result<Vec<Object>> {
        let mut objects = Vec::new();
        let mut token = None::<String>;
        loop {
            let mut query = vec![("list-type", "2".to_owned())];
            if let Some(token) = &token {
                query.push(("continuation-token", token.clone()));
            }
            let response = self
                .send(
                    client,
                    Method::GET,
                    "/",
                    &query,
                    &[],
                    EMPTY_SHA256,
                    Body::from(""),
                )
                .await?;
            let status = response.status();
            let text = response.text().await?;
            if !status.is_success() {
                bail!(
                    "listing the bucket failed: {status} {}",
                    error_message(&text)
                );
            }
            for contents in text.split("<Contents>").skip(1) {
                let (Some(key), Some(size)) = (tag(contents, "Key"), tag(contents, "Size")) else {
                    continue;
                };
                objects.push(Object {
                    key: unescape(&key),
                    size: size.parse().unwrap_or(0),
                });
            }
            token = tag(&text, "NextContinuationToken").map(|token| unescape(&token));
            if tag(&text, "IsTruncated").as_deref() != Some("true") || token.is_none() {
                return Ok(objects);
            }
        }
    }

    /// Uploads a file in one request, counting the bytes sent into `sent`.
    pub async fn put_file(
        &self,
        client: &Client,
        key: &str,
        path: &std::path::Path,
        sha256: &str,
        sent: Arc<AtomicU64>,
    ) -> Result<()> {
        let file = tokio::fs::File::open(path).await?;
        let size = file.metadata().await?.len();
        let stream =
            tokio_util::io::ReaderStream::with_capacity(file, 256 * 1024).inspect(move |chunk| {
                if let Ok(chunk) = chunk {
                    sent.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                }
            });
        let headers = [
            ("content-length", size.to_string()),
            ("x-amz-storage-class", "ONEZONE_IA".to_owned()),
        ];
        let response = self
            .send(
                client,
                Method::PUT,
                &format!("/{key}"),
                &[],
                &headers,
                sha256,
                Body::wrap_stream(stream),
            )
            .await?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            bail!("uploading {key} failed: {status} {}", error_message(&text));
        }
        Ok(())
    }

    pub async fn delete_object(&self, client: &Client, key: &str) -> Result<()> {
        let response = self
            .send(
                client,
                Method::DELETE,
                &format!("/{key}"),
                &[],
                &[],
                EMPTY_SHA256,
                Body::from(""),
            )
            .await?;
        let status = response.status();
        if !status.is_success() && status != StatusCode::NOT_FOUND {
            let text = response.text().await.unwrap_or_default();
            bail!("deleting {key} failed: {status} {}", error_message(&text));
        }
        Ok(())
    }

    /// A link anyone holding it can download the object with, valid for `expires` seconds.
    pub fn presigned_get(&self, key: &str, expires: u64) -> String {
        self.presign_at(key, expires, SystemTime::now())
    }

    fn presign_at(&self, key: &str, expires: u64, at: SystemTime) -> String {
        let (date, time) = timestamp(at);
        let scope = format!("{date}/{}/s3/aws4_request", self.region);
        let path = format!("/{key}");
        let mut query = vec![
            ("X-Amz-Algorithm", "AWS4-HMAC-SHA256".to_owned()),
            ("X-Amz-Credential", format!("{}/{scope}", self.access_key)),
            ("X-Amz-Date", time.clone()),
            ("X-Amz-Expires", expires.to_string()),
            ("X-Amz-SignedHeaders", "host".to_owned()),
        ];
        let canonical = format!(
            "GET\n{path}\n{}\nhost:{}\n\nhost\nUNSIGNED-PAYLOAD",
            canonical_query(&query),
            self.host
        );
        let signature = self.signature(&date, &time, &scope, &canonical);
        query.push(("X-Amz-Signature", signature));
        self.url(&path, &query)
    }

    #[allow(clippy::too_many_arguments)]
    async fn send(
        &self,
        client: &Client,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        extra: &[(&str, String)],
        payload_sha256: &str,
        body: Body,
    ) -> Result<reqwest::Response> {
        let (date, time) = timestamp(SystemTime::now());
        let scope = format!("{date}/{}/s3/aws4_request", self.region);
        let mut headers = vec![
            ("host", self.host.clone()),
            ("x-amz-content-sha256", payload_sha256.to_owned()),
            ("x-amz-date", time.clone()),
        ];
        headers.extend(extra.iter().map(|(name, value)| (*name, value.clone())));
        headers.sort_by(|a, b| a.0.cmp(b.0));
        let signed = headers
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
            .join(";");
        let canonical = format!(
            "{method}\n{path}\n{}\n{}\n{signed}\n{payload_sha256}",
            canonical_query(query),
            headers
                .iter()
                .map(|(name, value)| format!("{name}:{}\n", value.trim()))
                .collect::<String>(),
        );
        let signature = self.signature(&date, &time, &scope, &canonical);
        let mut request = client.request(method, self.url(path, query)).body(body);
        for (name, value) in &headers {
            if *name != "host" {
                request = request.header(*name, value);
            }
        }
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
            self.access_key
        );
        Ok(request
            .header("authorization", authorization)
            .send()
            .await?)
    }

    fn signature(&self, date: &str, time: &str, scope: &str, canonical: &str) -> String {
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{time}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical.as_bytes()))
        );
        let mut key = format!("AWS4{}", self.secret_key).into_bytes();
        for part in [date, self.region.as_str(), "s3", "aws4_request"] {
            key = sign(&key, part.as_bytes());
        }
        hex::encode(sign(&key, to_sign.as_bytes()))
    }
}

fn sign(key: &[u8], data: &[u8]) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data)
        .as_ref()
        .to_vec()
}

fn encode(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (byte as char).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

fn canonical_query(query: &[(&str, String)]) -> String {
    let mut pairs = query
        .iter()
        .map(|(name, value)| (encode(name), encode(value)))
        .collect::<Vec<_>>();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// `(YYYYMMDD, YYYYMMDDTHHMMSSZ)` in UTC.
fn timestamp(at: SystemTime) -> (String, String) {
    let seconds = at.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let (days, rest) = (seconds / 86_400, seconds % 86_400);
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let date = format!("{year:04}{month:02}{day:02}");
    let time = format!(
        "{date}T{:02}{:02}{:02}Z",
        rest / 3_600,
        rest % 3_600 / 60,
        rest % 60
    );
    (date, time)
}

fn tag(text: &str, name: &str) -> Option<String> {
    let start = text.find(&format!("<{name}>"))? + name.len() + 2;
    let end = text[start..].find(&format!("</{name}>"))?;
    Some(text[start..start + end].to_owned())
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn error_message(text: &str) -> String {
    tag(text, "Message")
        .or_else(|| tag(text, "Code"))
        .unwrap_or_else(|| text.chars().take(200).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn presigns_like_the_aws_example() {
        // From the AWS documentation for query-string authentication.
        let bucket = Bucket {
            name: "examplebucket".into(),
            region: "us-east-1".into(),
            host: "examplebucket.s3.amazonaws.com".into(),
            access_key: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
        };
        let at = UNIX_EPOCH + Duration::from_secs(1_369_353_600); // 2013-05-24T00:00:00Z
        let url = bucket.presign_at("test.txt", 86_400, at);
        assert!(url.contains(
            "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404&"
        ));
        assert!(url.starts_with("https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm"));
    }

    #[test]
    fn formats_utc_timestamps() {
        let at = UNIX_EPOCH + Duration::from_secs(1_797_444_867);
        assert_eq!(timestamp(at).1, "20261216T181427Z");
        assert_eq!(
            timestamp(UNIX_EPOCH + Duration::from_secs(951_782_400)).0,
            "20000229"
        );
    }

    #[test]
    fn reads_listings() {
        let xml = "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>images/ab</Key>\
                   <Size>12</Size></Contents><Contents><Key>a&amp;b</Key><Size>3</Size></Contents>\
                   </ListBucketResult>";
        let keys = xml
            .split("<Contents>")
            .skip(1)
            .map(|part| unescape(&tag(part, "Key").unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(keys, ["images/ab", "a&b"]);
    }
}
