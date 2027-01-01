//! Where a lineage or history destination writes, from the applied
//! `generation` resource.
//!
//! `rflow project apply` stores, besides each destination's `kind` and
//! `location`, either its absolute `directory` (a local directory) or its
//! `s3` value (an `s3://bucket/prefix` location): the bucket, the key prefix,
//! the endpoint, the region and the credentials reference. The reference is
//! the project's secret reference (`{env: [ID, SECRET]}` or `{file: PATH}`),
//! never a secret: the worker resolves it when it writes.

use serde_json::Value as Json;

/// Where one destination's objects are written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    /// An absolute local directory.
    Directory(String),
    /// A bucket and key prefix of an S3-compatible store.
    S3(S3Location),
}

impl Location {
    /// The location as the project names it: the directory, or
    /// `s3://bucket[/prefix]`.
    pub fn describe(&self) -> String {
        match self {
            Self::Directory(directory) => directory.clone(),
            Self::S3(s3) => s3.url(),
        }
    }
}

/// An `s3://bucket/prefix` destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Location {
    pub bucket: String,
    /// The key prefix, without leading or trailing `/`; empty for the
    /// bucket's root.
    pub prefix: String,
    /// `http://host[:port]` or `https://host[:port]`.
    pub endpoint: String,
    pub region: Option<String>,
    pub credentials: S3Credentials,
}

impl S3Location {
    pub fn url(&self) -> String {
        if self.prefix.is_empty() {
            format!("s3://{}", self.bucket)
        } else {
            format!("s3://{}/{}", self.bucket, self.prefix)
        }
    }
}

/// How the writing worker finds the destination's access key pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum S3Credentials {
    /// The names of the environment variables holding the access key ID
    /// and the secret access key.
    Env {
        access_key_id: String,
        secret_access_key: String,
    },
    /// The absolute path of an owner-private JSON file with
    /// `access_key_id` and `secret_access_key`.
    File(String),
}

/// The location of destination `name` from its applied values (`get` looks
/// a value up by path), or what is wrong with them.
pub(crate) fn applied<'a>(
    get: impl Fn(&str) -> Option<&'a Json>,
    name: &str,
) -> Result<Location, &'static str> {
    located(get, &format!("destinations.{name}"))
}

/// The location applied under `prefix` (`destinations.NAME` or
/// `imports.NAME`): its `directory` or its `s3` value.
pub(crate) fn located<'a>(
    get: impl Fn(&str) -> Option<&'a Json>,
    prefix: &str,
) -> Result<Location, &'static str> {
    if let Some(directory) = get(&format!("{prefix}.directory")) {
        return directory
            .as_str()
            .filter(|directory| directory.starts_with('/'))
            .map(|directory| Location::Directory(directory.to_owned()))
            .ok_or("destination directory");
    }
    let s3 = get(&format!("{prefix}.s3")).ok_or("destination directory")?;
    parse_s3(s3).map(Location::S3).ok_or("destination s3")
}

/// An `s3` location value, as `rflow project apply` stores a
/// destination's and a target's `artifacts: {s3: ...}` is passed to its
/// workers: `bucket`, `prefix`, `endpoint`, `region` (or null) and the
/// credentials reference. `None` when it is not one.
pub fn s3_location(value: &Json) -> Option<S3Location> {
    parse_s3(value)
}

fn parse_s3(value: &Json) -> Option<S3Location> {
    let object = value.as_object()?;
    let text = |key: &str| object.get(key).and_then(Json::as_str);
    let bucket = text("bucket").filter(|bucket| !bucket.is_empty())?;
    let prefix = text("prefix")?;
    let endpoint =
        text("endpoint").filter(|e| e.starts_with("http://") || e.starts_with("https://"))?;
    let region = match object.get("region") {
        None | Some(Json::Null) => None,
        Some(region) => Some(region.as_str()?.to_owned()),
    };
    let credentials = object.get("credentials")?.as_object()?;
    let credentials = match (credentials.get("env"), credentials.get("file")) {
        (Some(env), None) => match env.as_array()?.as_slice() {
            [id, secret] => S3Credentials::Env {
                access_key_id: id.as_str()?.to_owned(),
                secret_access_key: secret.as_str()?.to_owned(),
            },
            _ => return None,
        },
        (None, Some(file)) => {
            S3Credentials::File(file.as_str().filter(|f| f.starts_with('/'))?.to_owned())
        }
        _ => return None,
    };
    if prefix.starts_with('/') || prefix.ends_with('/') || object.len() != 5 {
        return None;
    }
    Some(S3Location {
        bucket: bucket.to_owned(),
        prefix: prefix.to_owned(),
        endpoint: endpoint.to_owned(),
        region,
        credentials,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn location(values: &[(&str, Json)]) -> Result<Location, &'static str> {
        applied(
            |path| values.iter().find(|(p, _)| *p == path).map(|(_, v)| v),
            "d",
        )
    }

    #[test]
    fn a_destination_is_a_directory_or_an_s3_location() {
        assert_eq!(
            location(&[("destinations.d.directory", json!("/srv/d"))]),
            Ok(Location::Directory("/srv/d".into()))
        );
        let s3 = json!({"bucket": "b-1", "prefix": "team/lineage",
            "endpoint": "http://127.0.0.1:9000", "region": null,
            "credentials": {"env": ["ID", "SECRET"]}});
        let found = location(&[("destinations.d.s3", s3.clone())]).unwrap();
        assert_eq!(found.describe(), "s3://b-1/team/lineage");
        let Location::S3(found) = found else {
            panic!("an s3 location")
        };
        assert_eq!(
            found.credentials,
            S3Credentials::Env {
                access_key_id: "ID".into(),
                secret_access_key: "SECRET".into()
            }
        );
        let mut file = s3.clone();
        file["credentials"] = json!({"file": "/etc/rflow/s3.json"});
        file["prefix"] = json!("");
        file["region"] = json!("eu-west-1");
        let Ok(Location::S3(found)) = location(&[("destinations.d.s3", file)]) else {
            panic!("an s3 location")
        };
        assert_eq!(found.url(), "s3://b-1");
        assert_eq!(found.region.as_deref(), Some("eu-west-1"));
        assert_eq!(
            found.credentials,
            S3Credentials::File("/etc/rflow/s3.json".into())
        );
        for broken in [
            json!({"bucket": "", "prefix": "", "endpoint": "http://h", "region": null,
                "credentials": {"env": ["A", "B"]}}),
            json!({"bucket": "b", "prefix": "/x", "endpoint": "http://h", "region": null,
                "credentials": {"env": ["A", "B"]}}),
            json!({"bucket": "b", "prefix": "", "endpoint": "ftp://h", "region": null,
                "credentials": {"env": ["A", "B"]}}),
            json!({"bucket": "b", "prefix": "", "endpoint": "http://h", "region": null,
                "credentials": {"env": ["A"]}}),
            json!({"bucket": "b", "prefix": "", "endpoint": "http://h", "region": null,
                "credentials": {"file": "relative.json"}}),
            json!({"bucket": "b", "prefix": "", "endpoint": "http://h", "region": null,
                "credentials": {"env": ["A", "B"]}, "secret": "x"}),
        ] {
            assert_eq!(
                location(&[("destinations.d.s3", broken)]),
                Err("destination s3")
            );
        }
        assert!(location(&[("destinations.d.directory", json!("relative"))]).is_err());
        assert!(location(&[]).is_err());
    }
}
