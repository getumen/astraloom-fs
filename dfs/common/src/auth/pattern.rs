//! The patterns and the verdict of policies. What these functions mean is
//! proved in formal/lean/Policy.lean. For `glob` Verus proves that it is the one
//! there (`unbounded.rs`), and for `verdict` the test compares all its steps.

use serde::{Deserialize, Serialize};

/// Whether `pattern`, with `*` for any text and `?` for any character, stands
/// for `text`. No other character is special, and every character of `text`
/// counts, line breaks too.
pub fn glob(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    super::unbounded::glob(&pattern, &text)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Effect {
    Allow,
    Deny,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// No statement applies.
    None,
    Allowed,
    Denied,
}

impl Verdict {
    /// What it is with one more statement that applies.
    fn with(self, effect: Effect) -> Verdict {
        match (self, effect) {
            (Verdict::Denied, _) | (_, Effect::Deny) => Verdict::Denied,
            (_, Effect::Allow) => Verdict::Allowed,
        }
    }
}

/// What the statements that apply to a request say together: one denial is
/// enough, wherever it stands.
pub fn verdict(applying: impl IntoIterator<Item = Effect>) -> Verdict {
    applying.into_iter().fold(Verdict::None, Verdict::with)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    /// The SHA-256 of the table that formal/lean/Policy.lean prints.
    const TABLE: &str = "2007b4f246221f2b831fdf2902f083d3aaf7ab4a20f59d2dbcb9fc988086fb8a";

    /// All lists of up to `n` of `items`, the short ones first, as `lists` in
    /// Policy.lean has them.
    fn lists<T: Copy>(items: &[T], n: usize) -> Vec<Vec<T>> {
        let mut all = vec![vec![]];
        let mut longest = 0..1;
        for _ in 0..n {
            for i in longest.clone() {
                for &item in items {
                    let mut list = all[i].clone();
                    list.push(item);
                    all.push(list);
                }
            }
            longest = longest.end..all.len();
        }
        all
    }

    /// Fails if glob or verdict is changed here and not in Policy.lean. With
    /// POLICY_TABLE (formal/check.sh), it is Lean's own output that is compared.
    #[test]
    fn policies_conform_to_those_proved_in_lean() {
        let strings = |items: &[char]| -> Vec<String> {
            let lists = lists(items, 4);
            lists.into_iter().map(String::from_iter).collect()
        };
        let texts = strings(&['a', 'b', '\n']);
        let mut table = String::new();
        for p in strings(&['a', 'b', '*', '?']) {
            let bits = texts.iter().map(|t| if glob(&p, t) { '1' } else { '0' });
            table += &format!("glob {p} {}\n", bits.collect::<String>());
        }
        let said = |v| match v {
            Verdict::None => "none",
            Verdict::Allowed => "allowed",
            Verdict::Denied => "denied",
        };
        let name = |e: &Effect| if *e == Effect::Allow { 'A' } else { 'D' };
        for v in [Verdict::None, Verdict::Allowed, Verdict::Denied] {
            for e in [Effect::Allow, Effect::Deny] {
                table += &format!("with {} {} {}\n", said(v), name(&e), said(v.with(e)));
            }
        }
        for l in lists(&[Effect::Allow, Effect::Deny], 4) {
            let v = said(verdict(l.iter().copied()));
            let l: String = l.iter().map(name).collect();
            table += &format!("verdict {l} {v}\n");
        }
        if let Ok(path) = std::env::var("POLICY_TABLE") {
            let proved = std::fs::read_to_string(path).unwrap();
            for (ours, proved) in table.lines().zip(proved.lines()) {
                assert_eq!(ours, proved);
            }
            assert_eq!(table.len(), proved.len());
        }
        assert_eq!(hex::encode(Sha256::digest(&table)), TABLE);
    }

    #[test]
    fn a_pattern_of_many_stars_is_fast() {
        assert!(!glob(&"*a".repeat(2000), &"a".repeat(1999)));
        assert!(glob("arn:*:photos/20??/*", "arn:x:photos/2026/a/ü\n.jpg"));
    }
}
