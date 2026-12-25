#!/usr/bin/env python3
"""Prints the specs of dfs/common/src/auth/unbounded.rs, which Verus proves the
Rust functions to give, as Lean functions. Only what these specs use is
translated; anything else is an error."""
import re
import sys

text = open(sys.argv[1]).read()
text = text.split("// BEGIN SPEC\n")[1].split("// END SPEC")[0]
functions = re.findall(
    r"^pub open spec fn (\w+)\((.*?)\) -> bool\s*(decreases [^{]*?,\s*)?\{\n(.*?)^\}\n", text, re.S | re.M)
if len(functions) != text.count(" fn ") or not functions:
    sys.exit("a spec has another form")

TYPES = {"int": "Int", "bool": "Bool", "Option<int>": "Option Int", "Seq<char>": "List Char"}
RULES = [
    (r"seq!\[", "["),
    (r"(\w+) is Some", r"\1.isSome"),
    (r"(\w+)->0", r"\1.get!"),
    (r"\.drop_first\(\)", ".tail"),
    (r"\.len\(\)", ".length"),
    (r"(\w+)\.take\((\d+)\)", r"(\1.take \2)"),
    (r"(\w+)\.skip\(([^()]*)\)", r"(\1.drop (\2))"),
    (r"\] \+ ", "] ++ "),
    (r"\b([pt])\[0\]", r"\1.head!"),
    (r"\bp\[1\]", "p.tail.head!"),
    (r"labels_spec\(([\w.]+)\)", r"labels_spec \1"),
    (r"glob_spec\(([\w.]+), ([\w.]+)\)", r"glob_spec \1 \2"),
    (r"==", "="),
    (r"\bif (.*?) \{", r"if \1 then ("),
    (r"\} else if (.*?) then \(", r") else if \1 then ("),
    (r"\} else \{", ") else ("),
    (r"\}", ")"),
]
for name, params, _, body in functions:
    params = [p.split(": ") for p in params.split(", ")]
    for rule, to in RULES:
        body = re.sub(rule, to, body)
    known = r"'.'|\d+|[a-z_]+(\.(isSome|get!|tail|length|head!|take|drop))*|<=|<|=|\+|-|&&|\|\||!|[()\[\],]"
    if re.sub(known, "", body).strip():
        sys.exit(f"{name}: not known: {re.sub(known, '', body).split()}")
    print(f"def {name} " + " ".join(f"({n} : {TYPES[t]})" for n, t in params) + " : Bool :=")
    print(body.rstrip())
    if f"{name} " in body:
        print("termination_by " + " + ".join(f"{n}.length" for n, _ in params) + "\ndecreasing_by all_goals (simp only [List.length_tail]; omega)")
    print()
