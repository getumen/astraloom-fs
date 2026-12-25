#!/usr/bin/env bash
# The proofs about authentication and authorization (Auth.lean), policies
# (Policy.lean) and the list of the Masters (MasterList.lean), and that the Rust code decides as the functions they are about:
# by a table of all inputs, or, where these have no bound, by a proof of Verus
# about the Rust code and one of Lean about what Verus proved (Unbounded.lean).
# Then changes to all these functions, each of which a proof or the comparison has
# to notice.
#
# LEAN: the executable of Lean 4.37.1, VERUS: that of Verus (formal/run_local.sh
# downloads both).
set -euo pipefail

: "${LEAN:?Set LEAN to the Lean executable}"
: "${VERUS:?Set VERUS to the Verus executable}"
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# The proofs of file $1 pass, each named in it by `#print axioms`, and rest on no
# more than the axioms of Lean's own logic (`sorry` would show as `sorryAx`).
proved() {
    local out
    out=$("$LEAN" "$1" 2>&1) || { echo "$out"; return 1; }
    if grep -qvE "^'[^']+' (does not depend on any axioms|depends on axioms: \[((propext|Classical\.choice|Quot\.sound)(, )?)+\])$" <<<"$out"; then
        echo "$out"
        echo "$1: a warning, or an axiom that is not Lean's own"
        return 1
    fi
    if [ "$(grep -cE '^(private )?theorem ' "$1")" -ne "$(($(wc -l <<<"$out") + $(grep -c '^private theorem ' "$1")))" ]; then
        echo "$1: a theorem without '#print axioms'"
        return 1
    fi
}

# The Rust functions give the answers that the ones in the files of $1 give.
same_as_rust() {
    "$LEAN" --run "$1/Auth.lean" "$tmp/auth.table" >/dev/null &&
        "$LEAN" --run "$1/Policy.lean" "$tmp/policy.table" >/dev/null &&
        "$LEAN" --run "$1/MasterList.lean" "$tmp/masters.table" >/dev/null &&
        AUTH_TABLE="$tmp/auth.table" POLICY_TABLE="$tmp/policy.table" \
            MASTERS_TABLE="$tmp/masters.table" \
            cargo test --locked --manifest-path "$root/Cargo.toml" -p dfs-common --lib \
            proved_in_lean >"$tmp/rust.log" 2>&1 &&
        grep -q '3 passed' "$tmp/rust.log"
}

unbounded="$root/dfs/common/src/auth/unbounded.rs"

# Verus proves that the functions of the file $1 give what their specs say,
# without anything that is only assumed.
verified() {
    "$VERUS" --no-cheating --crate-type=lib "$1" >"$tmp/verus.log" 2>&1 &&
        grep -qE '^verification results:: [1-9][0-9]* verified, 0 errors$' "$tmp/verus.log"
}

# The specs in the file $1 are the functions in the Lean files of $2.
specs_are_those_of_lean() {
    {
        sed '/^\/-! ## The table/,$d' "$2/Auth.lean"
        sed '/^\/-! ## The table/,$d' "$2/Policy.lean"
        python3 -I "$here/spec_to_lean.py" "$1"
        cat "$here/Unbounded.lean"
    } >"$tmp/unbounded.lean" && proved "$tmp/unbounded.lean"
}

for file in Auth Policy MasterList; do
    proved "$here/$file.lean"
    echo "$file.lean: $(grep -cE '^(private )?theorem ' "$here/$file.lean") theorems are proved"
done
same_as_rust "$here" || { cat "$tmp/rust.log"; exit 1; }
echo "The Rust functions give the same answers ($(cat "$tmp"/*.table | wc -l) lines)"

verified "$unbounded" || { cat "$tmp/verus.log"; exit 1; }
specs_are_those_of_lean "$unbounded" "$here"
echo "Those with inputs without a bound give the same for every input"

# $1: a file, $2: a line's text, that occurs once, $3: what to have instead.
broken() {
    local file=$1 from=$2 to=$3 by
    rm -rf "$tmp/broken" && mkdir "$tmp/broken"
    cp "$here"/*.lean "$tmp/broken"
    FROM=$from TO=$to python3 - "$tmp/broken/$file" <<'PY'
import os, sys
path = sys.argv[1]
text = open(path).read()
assert text.count(os.environ["FROM"]) == 1, "it occurs %d times" % text.count(os.environ["FROM"])
open(path, "w").write(text.replace(os.environ["FROM"], os.environ["TO"]))
PY
    if ! proved "$tmp/broken/$file" >/dev/null; then
        by="a proof"
    elif ! same_as_rust "$tmp/broken"; then
        by="the comparison"
    elif ! specs_are_those_of_lean "$unbounded" "$tmp/broken" >/dev/null; then
        by="the proof that the specs are the same"
    else
        echo "Nothing noticed that '$from' became '$to'" >&2
        exit 1
    fi
    echo "noticed by $by: $to"
}

permits='c.target op && (onPolicy op || !denied) && (!copies op || (c.source && !sourceDenied))'
broken Auth.lean "$permits" 'c.target op && (onPolicy op || !denied)'
broken Auth.lean "$permits" 'c.target op && (!copies op || (c.source && !sourceDenied))'
broken Auth.lean "$permits" 'c.target op && !denied && (!copies op || (c.source && !sourceDenied))'
broken Auth.lean "$permits" '(onPolicy op || !denied) && (!copies op || (c.source && !sourceDenied))'
broken Auth.lean '  | NotAllowed | ListBuckets => .None' '  | NotAllowed | ListBuckets | DeleteObjects => .None'
broken Auth.lean '  | ListObjects | ListUploads | HeadBucket' '  | CopyPart | ListObjects | ListUploads | HeadBucket'
broken Auth.lean 'decide (signedAt ≤ now + skew) &&' 'true &&'
broken Auth.lean 'decide (e ≤ maxExpires)' 'true'
broken Auth.lean 'def skew : Int := 900' 'def skew : Int := 959'
broken Auth.lean '|| !(header = "host" || isAmz header)' '|| !(header = "host")'
broken Auth.lean '|| !(header = "host" || isAmz header)' '|| !(isAmz header)'
broken Auth.lean 'Level.max (named.getD .None) (all.getD .None)' 'Level.max (named.getD .Read) (all.getD .None)'
broken Auth.lean 'def bySecret (_ : Id) (secret : Secret) : Secret := secret' \
    'def bySecret [Inhabited Secret] (_ : Id) (_ : Secret) : Secret := default'
by_host='match r.headers.filter (·.1 = "host") with'
broken Auth.lean "$by_host" 'match r.headers with'
broken Auth.lean "      if isName name then .Bucket name else .Unknown" "      .Bucket name"
broken Auth.lean "      if isName name then .Bucket name else .Unknown" "      if isName name then .Bucket name else .Path"
broken Auth.lean "    | none => .Unknown

/-- What is before" "    | none => .Path

/-- What is before"
broken Auth.lean "|| domains.contains host then .Path" "then .Path"
broken Auth.lean "    decide (host.drop (host.length - domain.length - 1) = '.' :: domain)" \
    "    decide (host.drop (host.length - domain.length) = domain)"
broken Auth.lean "    | .Bucket bucket => read (bucket ++ '/' :: rest)" "    | .Bucket _ => read rest"
broken Auth.lean "(c = '-' || (c = '.' && cs.head? != some '.'))" "(c = '-' || c = '/' || (c = '.' && cs.head? != some '.'))"
broken Auth.lean "p.head? != some '-' && p.head?" "p.head?"
broken Policy.lean "    else (p = '?' || p = c) && glob ps ts" "    else (p = '?' || p = c) && (glob ps ts || ts.isEmpty)"
broken Policy.lean "    if p = '*' then glob ps (c :: ts) || glob (p :: ps) ts" \
    "    if p = '*' then glob ps (c :: ts) || (c != '\\n' && glob (p :: ps) ts)"
broken Policy.lean '  | .Allow :: rest => if verdict rest = .Denied then .Denied else .Allowed' '  | .Allow :: _ => .Allowed'
broken Policy.lean '  | [] => .None' '  | [] => .Allowed'
broken Policy.lean '  | .Denied, _ | _, .Deny => .Denied' '  | _, .Deny => .Denied'

# The same with the Rust functions that have no table. $1 occurs once in them.
# With a third argument the spec is changed, too, and Lean has to notice.
broken_rust() {
    local by
    FROM=$1 TO=$2 SPEC_FROM=${3-} SPEC_TO=${4-} python3 - "$unbounded" "$tmp/unbounded.rs" <<'PY'
import os, sys
text = open(sys.argv[1]).read()
for at, to in ("FROM", "TO"), ("SPEC_FROM", "SPEC_TO"):
    if os.environ[at]:
        assert text.count(os.environ[at]) == 1, "it occurs %d times" % text.count(os.environ[at])
        text = text.replace(os.environ[at], os.environ[to])
open(sys.argv[2], "w").write(text)
PY
    if ! verified "$tmp/unbounded.rs"; then
        # Not because it does not compile.
        grep -qE '^verification results:: [0-9]+ verified, [1-9]' "$tmp/verus.log" ||
            { cat "$tmp/verus.log"; exit 1; }
        by="Verus"
    elif ! specs_are_those_of_lean "$tmp/unbounded.rs" "$here" >/dev/null; then
        by="the proof that the specs are the same"
    else
        echo "Nothing noticed that '$1' became '$2'" >&2
        exit 1
    fi
    # Each of the two is seen to notice something.
    [ "$by" != Verus ] || [ -z "${3-}" ] || { echo "Verus did not pass '$2'" >&2; exit 1; }
    echo "noticed by $by: $2"
}

broken_rust 'let (signed_at, now) = (signed_at as i128, now as i128);' 'let (signed_at, now) = (signed_at as i128, now as i32 as i128);'
broken_rust '        None => now <= signed_at + SKEW_SECS as i128,' '        None => now < signed_at + SKEW_SECS as i128,'
broken_rust '0 < expires && expires <= MAX_EXPIRES_SECS' '0 < expires'
broken_rust "let matters = same(header, &['h', 'o', 's', 't'])" "let matters = same(header, &['h', 'o', 's'])"
broken_rust "|| starts_with(header, &['x', '-', 'a', 'm', 'z', '-']);" "|| same(header, &['x', '-', 'a', 'm', 'z', '-']);"
broken_rust '            star = Some((at, from + 1));' '            star = None;'
broken_rust '            t = from + 1;' '            t = t + 1;'
broken_rust "        if pattern[p] != '*' {" "        if pattern[p] != '*' && pattern[p] != '?' {"
broken_rust '    host[dot] == '"'.'" '    true'
broken_rust "        if host[dot + 1 + i] != domain[i] {" "        if host[i] != domain[i] {"
broken_rust "(c == '-' || (c == '.' && name[i + 1] != '.'))" "(c == '-' || c == '.')"
broken_rust 'name.len() > 63 ||' 'name.len() > 64 ||'
spec='    signed_at <= now + 900 && if expires is Some {
        0 < expires->0 && expires->0 <= 604800 && now <= signed_at + expires->0
    } else {
        now <= signed_at + 900'
broken_rust 'const SKEW_SECS: i64 = 900;' 'const SKEW_SECS: i64 = 959;' "$spec" "${spec//900/959}"
broken_rust '        Some(expires) => 0 < expires && expires' '        Some(expires) => 0 <= expires && expires' \
    '        0 < expires->0 &&' '        0 <= expires->0 &&'
broken_rust "|| starts_with(header, &['x', '-', 'a', 'm', 'z', '-']);" "|| starts_with(header, &['x', '-', 'a', 'm', 'z']);" \
    "(6 <= header.len() && header.take(6) == seq!['x', '-', 'a', 'm', 'z', '-'])" "(5 <= header.len() && header.take(5) == seq!['x', '-', 'a', 'm', 'z'])"

broken_rust "(c == '-' || (c == '.' && name[i + 1] != '.'))" "(c == '-' || c == '/' || (c == '.' && name[i + 1] != '.'))" \
    "(p[0] == '-' || (p[0] == '.'" "(p[0] == '-' || p[0] == '/' || (p[0] == '.'"

# Broken variants of MasterList.lean.
adopt='heard.cluster = held.cluster ∧ held.number < heard.number then'
broken MasterList.lean "$adopt" 'held.number < heard.number then'
broken MasterList.lean "$adopt" 'heard.cluster = held.cluster then'
broken MasterList.lean 'then m.number else m.number + 1' 'then m.number else m.number'
broken MasterList.lean 'if r.disk = disk then (m.put' 'if r.disk = disk ∨ r.listed = false then (m.put'
broken MasterList.lean 'if silent then (m.put id { r with listed := false }, true)' \
    'if silent then ({ m.put id { r with listed := false } with records := fun i => if i = id then none else m.records i }, true)'
broken MasterList.lean '| some r => if silent then (m.put' '| some r => if silent ∨ r.listed then (m.put'
broken MasterList.lean '⟨disk, address, true⟩, true) else' '⟨disk, address, r.listed⟩, true) else'
broken MasterList.lean '⟨disk, address, true⟩, true) else' '⟨disk, r.address, true⟩, true) else'
broken MasterList.lean 'once (held ++ seeds)' 'once held'
broken MasterList.lean 'once (held ++ seeds)' 'if held.isEmpty then once seeds else once held'
broken MasterList.lean 'once (held ++ seeds)' 'held ++ seeds'
