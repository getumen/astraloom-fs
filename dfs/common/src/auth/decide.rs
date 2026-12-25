//! What a request is about and does, and whether it may: the decisions of the S3 gateway,
//! without I/O.
//!
//! `formal/lean/Auth.lean` has the same functions and proves what they
//! guarantee; the test at the end compares both for every input. Those with
//! inputs without a bound are in `unbounded.rs`, for a proof instead. The gateway
//! runs the `Operation` that it has authorized, so there is one reading of a
//! request, not two.

pub use super::unbounded::{in_time, MAX_EXPIRES_SECS};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Get,
    Put,
    Post,
    Delete,
    Head,
    Other,
}

/// Where a request is sent to, by its host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    /// The path begins with the bucket.
    Path,
    /// The host names the bucket, and the path is the key.
    Bucket(String),
    /// None of the gateway's hosts, and refused: whoever sent it could mean a
    /// bucket by the host, and by the path the gateway would take another one.
    Unknown,
}

/// `host` is in lower case and without the port; `address` is whether it is an IP
/// address, which has no names under it. Without domains the host does not count.
pub fn place(domains: &[String], host: &str, address: bool) -> Place {
    if domains.is_empty() || address || domains.iter().any(|d| d == host) {
        return Place::Path;
    }
    let host: Vec<char> = host.chars().collect();
    for domain in domains {
        let domain: Vec<char> = domain.chars().collect();
        if super::unbounded::under(&host, &domain) {
            let name = &host[..host.len() - domain.len() - 1];
            if super::unbounded::is_name(name) {
                return Place::Bucket(name.iter().collect());
            }
            break;
        }
    }
    Place::Unknown
}

/// The bucket and the key that a request is about, by its path, which is
/// decoded. Both are empty for the root, and the key for a bucket. None if the
/// request is malformed.
pub fn names(place: &Place, path: &str) -> Option<(String, String)> {
    let rest = path.strip_prefix('/')?;
    let path = match place {
        Place::Unknown => return None,
        Place::Path => rest.to_string(),
        Place::Bucket(bucket) => format!("{bucket}/{rest}"),
    };
    let (bucket, key) = path.split_once('/').unwrap_or((&path, ""));
    if bucket.is_empty() && !path.is_empty() {
        return None;
    }
    Some((bucket.to_string(), key.to_string()))
}

pub fn target(bucket: &str, key: &str) -> Target {
    match (bucket, key) {
        ("", _) => Target::Root,
        (_, "") => Target::Bucket,
        _ => Target::Object,
    }
}

/// What a request names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Root,
    Bucket,
    Object,
}

/// What decides which operation a request is: whether these are there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    pub method: Method,
    pub target: Target,
    pub policy: bool,
    pub acl: bool,
    pub cors: bool,
    pub delete: bool,
    pub uploads: bool,
    pub tagging: bool,
    pub attributes: bool,
    pub upload_id: bool,
    pub part_number: bool,
    /// The header `x-amz-copy-source`.
    pub copy_source: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    /// Answered with 405.
    NotAllowed,
    ListBuckets,
    ListObjects,
    ListUploads,
    HeadBucket,
    CreateBucket,
    DeleteBucket,
    GetBucketPolicy,
    PutBucketPolicy,
    DeleteBucketPolicy,
    GetBucketAcl,
    PutBucketAcl,
    GetBucketCors,
    PutBucketCors,
    DeleteBucketCors,
    /// Many objects in one request; each is authorized as a `DeleteObject`.
    DeleteObjects,
    GetObject,
    HeadObject,
    PutObject,
    CopyObject,
    DeleteObject,
    GetObjectAcl,
    PutObjectAcl,
    GetObjectTagging,
    PutObjectTagging,
    DeleteObjectTagging,
    GetObjectAttributes,
    CreateUpload,
    UploadPart,
    CopyPart,
    CompleteUpload,
    AbortUpload,
    ListParts,
}

/// Which operation a request is.
pub fn operation(s: &Shape) -> Operation {
    use Method::*;
    use Operation::*;
    match s.target {
        Target::Root => match s.method {
            Get => ListBuckets,
            _ => NotAllowed,
        },
        Target::Bucket if s.policy => match s.method {
            Get => GetBucketPolicy,
            Put => PutBucketPolicy,
            Delete => DeleteBucketPolicy,
            _ => NotAllowed,
        },
        Target::Bucket if s.acl => match s.method {
            Get => GetBucketAcl,
            Put => PutBucketAcl,
            _ => NotAllowed,
        },
        Target::Bucket if s.cors => match s.method {
            Get => GetBucketCors,
            Put => PutBucketCors,
            Delete => DeleteBucketCors,
            _ => NotAllowed,
        },
        // Tags of buckets are not kept. Without this, a PUT would create one.
        Target::Bucket if s.tagging => NotAllowed,
        Target::Bucket => match s.method {
            Post if s.delete => DeleteObjects,
            Get if s.uploads => ListUploads,
            Get => ListObjects,
            Put => CreateBucket,
            Delete => DeleteBucket,
            Head => HeadBucket,
            _ => NotAllowed,
        },
        Target::Object if s.acl => match s.method {
            Get => GetObjectAcl,
            Put => PutObjectAcl,
            _ => NotAllowed,
        },
        Target::Object if s.tagging => match s.method {
            Get => GetObjectTagging,
            Put => PutObjectTagging,
            Delete => DeleteObjectTagging,
            _ => NotAllowed,
        },
        Target::Object if s.upload_id => match s.method {
            Put if s.part_number && s.copy_source => CopyPart,
            Put if s.part_number => UploadPart,
            Post => CompleteUpload,
            Delete => AbortUpload,
            Get => ListParts,
            _ => NotAllowed,
        },
        Target::Object => match s.method {
            Post if s.uploads => CreateUpload,
            Get if s.attributes => GetObjectAttributes,
            Get => GetObject,
            Head => HeadObject,
            Put if s.copy_source => CopyObject,
            Put => PutObject,
            Delete => DeleteObject,
            _ => NotAllowed,
        },
    }
}

/// What an access key may do in a bucket. Each level has those before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    None,
    /// Lists and reads objects.
    Read,
    /// Writes and deletes them.
    Write,
    /// Everything: also the bucket itself and its settings.
    Admin,
}

/// The level of a key in a bucket: of what it has for that one by name and for
/// all, the higher.
pub fn level(named: Option<Level>, all: Option<Level>) -> Level {
    named.unwrap_or(Level::None).max(all.unwrap_or(Level::None))
}

/// The level that an operation needs in its bucket.
pub fn needs(op: Operation) -> Level {
    use Operation::*;
    match op {
        // Nothing is done, or, for the list, only what the caller has a level
        // for is shown.
        NotAllowed | ListBuckets => Level::None,
        ListObjects | ListUploads | HeadBucket | GetObject | HeadObject | GetObjectAcl
        | GetObjectTagging | GetObjectAttributes | ListParts => Level::Read,
        DeleteObjects | PutObject | CopyObject | DeleteObject | PutObjectAcl | PutObjectTagging
        | DeleteObjectTagging | CreateUpload | UploadPart | CopyPart | CompleteUpload
        | AbortUpload => Level::Write,
        CreateBucket | DeleteBucket | GetBucketPolicy | PutBucketPolicy | DeleteBucketPolicy
        | GetBucketAcl | PutBucketAcl | GetBucketCors | PutBucketCors | DeleteBucketCors => {
            Level::Admin
        }
    }
}

/// Whether the operation reads another object, of `x-amz-copy-source`.
pub fn copies(op: Operation) -> bool {
    matches!(op, Operation::CopyObject | Operation::CopyPart)
}

/// Whether the operation is about the bucket policy. That does not apply to it,
/// or a mistake in it could not be corrected.
pub fn on_policy(op: Operation) -> bool {
    use Operation::*;
    matches!(op, GetBucketPolicy | PutBucketPolicy | DeleteBucketPolicy)
}

/// Who asks, with the rights to what is asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Caller {
    /// An access key: its levels in the bucket and in that of the copy source.
    Key { bucket: Level, source: Level },
    /// A session: whether the policies of its role allow the action on the
    /// resource, and reading the copy source.
    Role { target: bool, source: bool },
}

/// Whether the request may do `op`. The last two: whether the policy of the
/// bucket denies it, and that of the copy source's bucket reading from it.
pub fn permits(op: Operation, caller: Caller, denied: bool, source_denied: bool) -> bool {
    let (target, source) = match caller {
        Caller::Key { bucket, source } => (bucket >= needs(op), source >= Level::Read),
        Caller::Role { target, source } => (target, source),
    };
    target && (on_policy(op) || !denied) && (!copies(op) || (source && !source_denied))
}

/// `unbounded::is_covered`, for a name in lower case.
pub fn is_covered(header: &str, signed: bool) -> bool {
    let header: Vec<char> = header.chars().collect();
    super::unbounded::is_covered(&header, signed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::fmt::Write;

    /// SHA-256 of the table that both sides have to give. `formal/check.sh`
    /// compares the tables themselves (`AUTH_TABLE`).
    const TABLE: &str = "105c36e3cb613bd819037135a1512867abfa2bc23fad65d9830eb84f04e7f152";

    const METHODS: [Method; 6] = [
        Method::Get,
        Method::Put,
        Method::Post,
        Method::Delete,
        Method::Head,
        Method::Other,
    ];
    const LEVELS: [Level; 4] = [Level::None, Level::Read, Level::Write, Level::Admin];

    fn bit(b: bool) -> char {
        if b {
            '1'
        } else {
            '0'
        }
    }

    /// All texts of up to `n` of `chars`, the short ones first.
    fn texts(chars: &[char], n: usize) -> Vec<String> {
        let mut all = vec![String::new()];
        let mut longest = 0..1;
        for _ in 0..n {
            for i in longest.clone() {
                all.extend(
                    chars
                        .iter()
                        .map(|c| format!("{}{c}", all[i]))
                        .collect::<Vec<_>>(),
                );
            }
            longest = longest.end..all.len();
        }
        all
    }

    /// The answers for every input, but for a sample of times, headers, hosts and
    /// paths.
    fn table() -> String {
        let mut out = String::new();
        let mut ops = Vec::new();
        for method in METHODS {
            for target in [Target::Root, Target::Bucket, Target::Object] {
                for flags in 0..1u32 << 10 {
                    let on = |i: u32| flags >> i & 1 == 1;
                    let op = operation(&Shape {
                        method,
                        target,
                        policy: on(0),
                        acl: on(1),
                        cors: on(2),
                        delete: on(3),
                        uploads: on(4),
                        tagging: on(5),
                        attributes: on(6),
                        upload_id: on(7),
                        part_number: on(8),
                        copy_source: on(9),
                    });
                    writeln!(out, "op {method:?} {target:?} {flags} {op:?}").unwrap();
                    if !ops.contains(&op) {
                        ops.push(op);
                    }
                }
            }
        }
        for op in ops {
            let mut callers = Vec::new();
            for bucket in LEVELS {
                callers.extend(LEVELS.map(|source| Caller::Key { bucket, source }));
            }
            for target in [false, true] {
                callers.extend([false, true].map(|source| Caller::Role { target, source }));
            }
            write!(out, "may {op:?} ").unwrap();
            for caller in callers {
                for (denied, source) in [(false, false), (false, true), (true, false), (true, true)]
                {
                    out.push(bit(permits(op, caller, denied, source)));
                }
            }
            out.push('\n');
        }
        let grants: Vec<_> = std::iter::once(None).chain(LEVELS.map(Some)).collect();
        for named in &grants {
            for all in &grants {
                writeln!(out, "level {:?}", level(*named, *all)).unwrap();
            }
        }
        let now = 10_000_000;
        for expires in [
            None,
            Some(-1),
            Some(0),
            Some(1),
            Some(604_800),
            Some(604_801),
        ] {
            let bounds = [-900, 0, 1, 900, 604_800, 604_801];
            for ago in bounds.iter().flat_map(|b| [b - 1, *b, b + 1]) {
                let ok = bit(in_time(now - ago, now, expires));
                writeln!(out, "time {ago} {} {ok}", expires.unwrap_or(-2)).unwrap();
            }
        }
        for header in [
            "host",
            "x-amz-date",
            "x-amz-content-sha256",
            "x-amz-security-token",
            "x-amz-copy-source",
            "x-amz-",
            "x-am",
            "range",
        ] {
            let (no, yes) = (is_covered(header, false), is_covered(header, true));
            writeln!(out, "header {header} {}{}", bit(no), bit(yes)).unwrap();
        }
        let mut before = texts(&['a', '-', '.', '/'], 4);
        before.extend([62, 63, 64].map(|n| "a".repeat(n)));
        for domains in ["", "d", "d,e", "b.d,e", "e,d"] {
            let list: Vec<String> = domains.split(',').map(str::to_string).collect();
            let list = if domains.is_empty() { &[] } else { &list[..] };
            for after in ["", "d", ".d", ".e", ".b.d", ".d.e"] {
                for before in &before {
                    let host = format!("{before}{after}");
                    let said = |address| match place(list, &host, address) {
                        Place::Path => "path".to_string(),
                        Place::Bucket(name) => format!("bucket {name}"),
                        Place::Unknown => "unknown".to_string(),
                    };
                    writeln!(out, "place {domains} {host} {}", said(false)).unwrap();
                    if before.is_empty() {
                        writeln!(out, "address {domains} {host} {}", said(true)).unwrap();
                    }
                }
            }
        }
        for place in [Place::Path, Place::Unknown, Place::Bucket("b".into())] {
            for path in texts(&['/', 'a', 'b'], 5) {
                let said = names(&place, &path).map_or("malformed".to_string(), |(bucket, key)| {
                    format!("{:?} {bucket} {key}", target(&bucket, &key))
                });
                writeln!(out, "names {path} {said}").unwrap();
            }
        }
        out
    }

    #[test]
    fn the_decisions_conform_to_those_proved_in_lean() {
        let table = table();
        if let Ok(path) = std::env::var("AUTH_TABLE") {
            let lean = std::fs::read_to_string(path).unwrap();
            for (n, (rust, lean)) in table.lines().zip(lean.lines()).enumerate() {
                assert_eq!(rust, lean, "line {}", n + 1);
            }
            assert_eq!(table.len(), lean.len());
        }
        let digest = Sha256::digest(table.as_bytes());
        let digest: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(digest, TABLE, "{} lines", table.lines().count());
    }
}
