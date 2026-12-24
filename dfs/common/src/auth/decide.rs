//! What a request does and whether it may: the decisions of the S3 gateway,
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

/// What the path of a request names.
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
    const TABLE: &str = "6aecf5b5c7df388010f21cd751b7e946ff11e62a25f28434148c2c34b2ec2e03";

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

    /// The answers for every input, but for a sample of times and headers.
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
