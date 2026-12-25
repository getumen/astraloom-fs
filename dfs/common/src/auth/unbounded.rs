//! The decisions of `decide.rs` and `pattern.rs` whose inputs have no bound, so
//! that no table has them all. Verus proves for every input that each gives what
//! its `spec` says, and `formal/lean/Unbounded.lean` that these are the functions
//! that the theorems in Lean are about.

use vstd::prelude::*;

verus! {

/// How far the clocks may be apart.
pub const SKEW_SECS: i64 = 900;

/// The longest time that a presigned URL can be valid for.
pub const MAX_EXPIRES_SECS: i64 = 604_800;

// formal/lean/check.sh translates what is between these two lines to Lean.
// BEGIN SPEC
pub open spec fn in_time_spec(signed_at: int, now: int, expires: Option<int>) -> bool {
    signed_at <= now + 900 && if expires is Some {
        0 < expires->0 && expires->0 <= 604800 && now <= signed_at + expires->0
    } else {
        now <= signed_at + 900
    }
}

pub open spec fn is_covered_spec(header: Seq<char>, signed: bool) -> bool {
    signed
    || header == seq!['x', '-', 'a', 'm', 'z', '-', 'c', 'o', 'n', 't', 'e', 'n', 't', '-', 's', 'h', 'a', '2', '5', '6']
    || header == seq!['x', '-', 'a', 'm', 'z', '-', 'd', 'a', 't', 'e']
    || header == seq!['x', '-', 'a', 'm', 'z', '-', 's', 'e', 'c', 'u', 'r', 'i', 't', 'y', '-', 't', 'o', 'k', 'e', 'n']
    || !(header == seq!['h', 'o', 's', 't'] || (6 <= header.len() && header.take(6) == seq!['x', '-', 'a', 'm', 'z', '-']))
}

pub open spec fn glob_spec(p: Seq<char>, t: Seq<char>) -> bool
    decreases p.len() + t.len(),
{
    if p.len() == 0 {
        t.len() == 0
    } else if t.len() == 0 {
        p[0] == '*' && glob_spec(p.drop_first(), t)
    } else if p[0] == '*' {
        glob_spec(p.drop_first(), t) || glob_spec(p, t.drop_first())
    } else {
        (p[0] == '?' || p[0] == t[0]) && glob_spec(p.drop_first(), t.drop_first())
    }
}

/// `host` is a name in the domain: something, a dot, and the domain.
pub open spec fn under_spec(host: Seq<char>, domain: Seq<char>) -> bool {
    domain.len() + 1 < host.len() && host.skip(host.len() - domain.len() - 1) == seq!['.'] + domain
}

/// Letters and digits, and between them hyphens and single dots.
pub open spec fn labels_spec(p: Seq<char>) -> bool
    decreases p.len(),
{
    if p.len() == 0 {
        true
    } else {
        (('a' <= p[0] && p[0] <= 'z') || ('0' <= p[0] && p[0] <= '9')
            || (1 < p.len() && (p[0] == '-' || (p[0] == '.' && !(p[1] == '.')))))
            && labels_spec(p.drop_first())
    }
}

pub open spec fn is_name_spec(p: Seq<char>) -> bool {
    3 <= p.len() && p.len() <= 63 && !(p[0] == '-') && !(p[0] == '.') && labels_spec(p)
}
// END SPEC

/// Whether a request that was signed at `signed_at` counts at `now` (seconds).
/// `expires` is that of a presigned URL.
pub fn in_time(signed_at: i64, now: i64, expires: Option<i64>) -> (r: bool)
    ensures
        r == in_time_spec(
            signed_at as int,
            now as int,
            if expires is Some { Some(expires->0 as int) } else { None },
        ),
{
    // In i128, where no sum of these overflows.
    let (signed_at, now) = (signed_at as i128, now as i128);
    let not_from_the_future = signed_at <= now + SKEW_SECS as i128;
    let not_too_old = match expires {
        Some(expires) => 0 < expires && expires <= MAX_EXPIRES_SECS
            && now <= signed_at + expires as i128,
        None => now <= signed_at + SKEW_SECS as i128,
    };
    not_from_the_future && not_too_old
}

fn starts_with(text: &[char], start: &[char]) -> (r: bool)
    ensures
        r == (start@.len() <= text@.len() && text@.take(start@.len() as int) == start@),
{
    if text.len() < start.len() {
        return false;
    }
    let mut i = 0;
    while i < start.len()
        invariant
            i <= start.len() <= text.len(),
            forall|k: int| 0 <= k < i ==> text@[k] == start@[k],
        decreases start.len() - i,
    {
        if text[i] != start[i] {
            assert(text@.take(start@.len() as int)[i as int] != start@[i as int]);
            return false;
        }
        i += 1;
    }
    assert(text@.take(start@.len() as int) =~= start@);
    true
}

fn same(a: &[char], b: &[char]) -> (r: bool)
    ensures
        r == (a@ == b@),
{
    let r = a.len() == b.len() && starts_with(a, b);
    proof {
        if a@.len() == b@.len() {
            assert(a@.take(b@.len() as int) =~= a@);
        }
    }
    r
}

/// Whether the signature covers a header, by its name in lower case, or the
/// request has to be refused: whoever passes a presigned URL on could add it.
/// Those of the exceptions are in what is signed in another way.
pub fn is_covered(header: &[char], signed: bool) -> (r: bool)
    ensures
        r == is_covered_spec(header@, signed),
{
    let elsewhere = same(header, &['x', '-', 'a', 'm', 'z', '-', 'c', 'o', 'n', 't', 'e', 'n', 't', '-', 's', 'h', 'a', '2', '5', '6'])
        || same(header, &['x', '-', 'a', 'm', 'z', '-', 'd', 'a', 't', 'e'])
        || same(header, &['x', '-', 'a', 'm', 'z', '-', 's', 'e', 'c', 'u', 'r', 'i', 't', 'y', '-', 't', 'o', 'k', 'e', 'n']);
    let matters = same(header, &['h', 'o', 's', 't'])
        || starts_with(header, &['x', '-', 'a', 'm', 'z', '-']);
    signed || elsewhere || !matters
}

/// `glob_spec` from the `i`th character of the pattern and the `j`th of the text.
spec fn fits(p: Seq<char>, t: Seq<char>, i: int, j: int) -> bool {
    0 <= i <= p.len() && 0 <= j <= t.len() && glob_spec(p.skip(i), t.skip(j))
}

proof fn fits_step(p: Seq<char>, t: Seq<char>, i: int, j: int)
    requires
        0 <= i <= p.len(),
        0 <= j <= t.len(),
    ensures
        i == p.len() ==> fits(p, t, i, j) == (j == t.len()),
        i < p.len() && p[i] == '*' ==> fits(p, t, i, j) == (fits(p, t, i + 1, j) || fits(p, t, i, j + 1)),
        i < p.len() && p[i] != '*' ==> fits(p, t, i, j) == (j < t.len() && (p[i] == '?' || p[i] == t[j])
            && fits(p, t, i + 1, j + 1)),
{
    if i < p.len() {
        assert(p.skip(i)[0] == p[i]);
        assert(p.skip(i).drop_first() =~= p.skip(i + 1));
    }
    if j < t.len() {
        assert(t.skip(j)[0] == t[j]);
        assert(t.skip(j).drop_first() =~= t.skip(j + 1));
    }
}

/// A `*` can take what is between as well.
proof fn star_takes_more(p: Seq<char>, t: Seq<char>, i: int, j: int, k: int)
    requires
        0 <= i < p.len(),
        p[i] == '*',
        0 <= j <= k,
        fits(p, t, i, k),
    ensures
        fits(p, t, i, j),
    decreases k - j,
{
    if j < k {
        star_takes_more(p, t, i, j + 1, k);
        fits_step(p, t, i, j);
    }
}

/// What stands before `to` without a `*` takes one character for each of its own.
proof fn plain_takes_its_length(p: Seq<char>, t: Seq<char>, i: int, to: int, j: int)
    requires
        0 <= i <= to <= p.len(),
        forall|k: int| i <= k < to ==> p[k] != '*',
        fits(p, t, i, j),
    ensures
        fits(p, t, to, j + (to - i)),
    decreases to - i,
{
    if i < to {
        fits_step(p, t, i, j);
        plain_takes_its_length(p, t, i + 1, to, j + 1);
    }
}

/// If the `*` at `at` can begin its rest at `from` or later, so can what follows
/// at `to` that much later.
proof fn star_then_plain(p: Seq<char>, t: Seq<char>, at: int, to: int, from: int) -> (k: int)
    requires
        0 <= at < to <= p.len(),
        p[at] == '*',
        forall|k: int| at < k < to ==> p[k] != '*',
        fits(p, t, at, from),
    ensures
        k >= from + (to - at - 1),
        fits(p, t, to, k),
    decreases t.len() - from,
{
    fits_step(p, t, at, from);
    if fits(p, t, at + 1, from) {
        plain_takes_its_length(p, t, at + 1, to, from);
        from + (to - at - 1)
    } else {
        star_then_plain(p, t, at, to, from + 1)
    }
}

/// Whether `pattern`, with `*` for any text and `?` for any character, stands
/// for `text`.
pub fn glob(pattern: &[char], text: &[char]) -> (r: bool)
    ensures
        r == glob_spec(pattern@, text@),
{
    let mut p: usize = 0;
    let mut t: usize = 0;
    // The last `*`, and the text from where what follows it is tried. An
    // earlier one never has to take more.
    let mut star: Option<(usize, usize)> = None;
    proof {
        assert(pattern@.skip(0) =~= pattern@);
        assert(text@.skip(0) =~= text@);
    }
    while t < text.len()
        invariant
            p <= pattern.len(),
            t <= text.len(),
            star is Some ==> {
                let (at, from) = star->0;
                &&& at < p
                &&& from <= t
                &&& t - from == p - at - 1
                &&& pattern@[at as int] == '*'
                &&& forall|k: int| at < k < p ==> pattern@[k] != '*'
            },
            glob_spec(pattern@, text@) == (fits(pattern@, text@, p as int, t as int) || (star is Some
                && fits(pattern@, text@, (star->0).0 as int, (star->0).1 + 1))),
        decreases
            pattern.len() - (if star is Some { (star->0).0 + 1 } else { 0 }),
            text.len() - (if star is Some { (star->0).1 as int } else { 0 }),
            text.len() - t,
    {
        proof {
            fits_step(pattern@, text@, p as int, t as int);
        }
        if p < pattern.len() && pattern[p] == '*' {
            proof {
                if star is Some && fits(pattern@, text@, (star->0).0 as int, (star->0).1 + 1) {
                    let k = star_then_plain(pattern@, text@, (star->0).0 as int, p as int, (star->0).1 + 1);
                    star_takes_more(pattern@, text@, p as int, t as int, k);
                }
            }
            star = Some((p, t));
            p += 1;
        } else if p < pattern.len() && (pattern[p] == '?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if let Some((at, from)) = star {
            proof {
                fits_step(pattern@, text@, at as int, from + 1);
            }
            star = Some((at, from + 1));
            p = at + 1;
            t = from + 1;
        } else {
            return false;
        }
    }
    proof {
        if star is Some && fits(pattern@, text@, (star->0).0 as int, (star->0).1 + 1) {
            let k = star_then_plain(pattern@, text@, (star->0).0 as int, p as int, (star->0).1 + 1);
            assert(false);
        }
    }
    while p < pattern.len()
        invariant
            p <= pattern.len(),
            t == text.len(),
            glob_spec(pattern@, text@) == fits(pattern@, text@, p as int, t as int),
        decreases pattern.len() - p,
    {
        proof {
            fits_step(pattern@, text@, p as int, t as int);
        }
        if pattern[p] != '*' {
            return false;
        }
        p += 1;
    }
    proof {
        fits_step(pattern@, text@, p as int, t as int);
    }
    true
}

/// Whether `host` is a name in `domain`, and not the domain itself.
pub fn under(host: &[char], domain: &[char]) -> (r: bool)
    ensures
        r == under_spec(host@, domain@),
{
    if host.len() <= domain.len() || host.len() - domain.len() == 1 {
        return false;
    }
    let dot = host.len() - domain.len() - 1;
    let mut i = 0;
    while i < domain.len()
        invariant
            i <= domain.len(),
            dot + 1 + domain.len() == host.len(),
            forall|k: int| 0 <= k < i ==> host@[dot + 1 + k] == domain@[k],
        decreases domain.len() - i,
    {
        if host[dot + 1 + i] != domain[i] {
            assert(host@.skip(dot as int)[i + 1] != (seq!['.'] + domain@)[i + 1]);
            return false;
        }
        i += 1;
    }
    proof {
        if host@[dot as int] == '.' {
            assert(host@.skip(dot as int) =~= seq!['.'] + domain@);
        } else {
            assert(host@.skip(dot as int)[0] != (seq!['.'] + domain@)[0]);
        }
    }
    host[dot] == '.'
}

/// Whether a bucket can have this name, by S3's rules for its characters and its
/// length.
pub fn is_name(name: &[char]) -> (r: bool)
    ensures
        r == is_name_spec(name@),
{
    if name.len() < 3 || name.len() > 63 || name[0] == '-' || name[0] == '.' {
        return false;
    }
    let mut i = 0;
    assert(name@.skip(0) =~= name@);
    while i < name.len()
        invariant
            i <= name.len(),
            labels_spec(name@) == labels_spec(name@.skip(i as int)),
        decreases name.len() - i,
    {
        let c = name[i];
        assert(name@.skip(i as int).drop_first() =~= name@.skip(i + 1));
        let alphanumeric = matches!(c, 'a'..='z' | '0'..='9');
        let between = i + 1 < name.len() && (c == '-' || (c == '.' && name[i + 1] != '.'));
        if !alphanumeric && !between {
            return false;
        }
        i += 1;
    }
    true
}

} // verus!
