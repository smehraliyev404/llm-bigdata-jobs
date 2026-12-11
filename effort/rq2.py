import ast, csv, io, os, tokenize
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "effort")
TASKS = ["a", "b", "c", "d"]

# label, framework, author, file pattern
VERSIONS = [
    ("MR hand",     "mr",     "hand", "jobs/mr/src/Task{T}.java"),
    ("MR LLM",      "mr",     "llm",  "jobs/llm/mr/src/Task{T}.java"),
    ("RDD hand",    "rdd",    "hand", "jobs/rdd/task_{t}.py"),
    ("RDD LLM",     "rdd",    "llm",  "jobs/llm/rdd/task_{t}.py"),
    ("DF hand",     "df",     "hand", "jobs/df/task_{t}.py"),
    ("DF LLM",      "df",     "llm",  "jobs/llm/df/task_{t}.py"),
    ("DF UDF hand", "df_udf", "hand", "jobs/df_udf/task_{t}.py"),
]
COLORS = {"mr": "#4C72B0", "rdd": "#DD8452", "df": "#55A868", "df_udf": "#8C8C8C"}

# ---------- lines of code ----------
SKIP = {tokenize.COMMENT, tokenize.NL, tokenize.NEWLINE, tokenize.INDENT,
        tokenize.DEDENT, tokenize.ENCODING, tokenize.ENDMARKER}

def py_loc(src):
    """Lines with real code; blank lines, comments and docstrings don't count."""
    doc = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) \
                and isinstance(node.value.value, str):
            doc.update(range(node.lineno, node.end_lineno + 1))
    lines = set()
    for tok in tokenize.generate_tokens(io.StringIO(src).readline):
        if tok.type not in SKIP:
            lines.update(n for n in range(tok.start[0], tok.end[0] + 1) if n not in doc)
    return len(lines)

def java_loc(src):
    """Remove // and /* */ comments (not inside strings), count non-blank lines."""
    out, i, n, state = [], 0, len(src), None
    while i < n:
        c, nxt = src[i], src[i + 1] if i + 1 < n else ""
        if state is None:
            if c == "/" and nxt == "/": state = "line"; i += 2; continue
            if c == "/" and nxt == "*": state = "block"; i += 2; continue
            if c == '"': state = "str"
            elif c == "'": state = "chr"
            out.append(c)
        elif state == "line":
            if c == "\n": state = None; out.append(c)
        elif state == "block":
            if c == "*" and nxt == "/": state = None; i += 2; continue
            if c == "\n": out.append(c)
        else:
            out.append(c)
            if c == "\\": out.append(nxt); i += 2; continue
            if (state == "str" and c == '"') or (state == "chr" and c == "'"): state = None
        i += 1
    return sum(1 for line in "".join(out).splitlines() if line.strip())

def count(path):
    with open(path, encoding="utf-8") as f:
        src = f.read()
    return java_loc(src) if path.endswith(".java") else py_loc(src)

loc = {}
for label, fw, author, pattern in VERSIONS:
    paths = [os.path.join(ROOT, pattern.format(T=t.upper(), t=t)) for t in TASKS]
    missing = [p for p in paths if not os.path.exists(p)]
    if missing:
        print(f"SKIP {label}: not found -> {os.path.relpath(missing[0], ROOT)}")
        continue
    loc[label] = [count(p) for p in paths]

# ---------- minutes from the time log ----------
minutes = defaultdict(lambda: [0] * len(TASKS))
with open(os.path.join(ROOT, "effort", "time-log.csv"), newline="", encoding="utf-8") as f:
    for row in csv.DictReader(f, skipinitialspace=True):
        impl = (row["impl"] or "").strip().lower()
        task = (row["task"] or "").strip().lower().replace("task", "").strip()
        if impl not in COLORS or task not in TASKS:
            print(f"BAD time-log row skipped: member={row['member']!r} "
                  f"task={row['task']!r} impl={row['impl']!r}")
            continue
        minutes[impl][TASKS.index(task)] += int(row["minutes"].strip())

# ---------- table ----------
out_csv = os.path.join(OUT, "rq2_table.csv")
with open(out_csv, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["framework", "author", "task", "loc", "minutes"])
    for label, fw, author, _ in VERSIONS:
        if label not in loc:
            continue
        for i, t in enumerate(TASKS):
            m = minutes[fw][i] if author == "hand" and fw in minutes else ""
            w.writerow([fw, author, t, loc[label][i], m])

def md_row(name, values):
    return f"| {name} | " + " | ".join(str(v) for v in values) + f" | {sum(values)} |"

print("\nTable 1. Lines of code (non-blank, non-comment)\n")
print("| Version | A | B | C | D | Total |\n|---|---|---|---|---|---|")
for label in loc:
    print(md_row(label, loc[label]))

print("\nTable 2. Development time in minutes (hand-written, self-reported)\n")
print("| Framework | A | B | C | D | Total |\n|---|---|---|---|---|---|")
for fw in COLORS:
    if fw in minutes:
        print(md_row(fw.upper(), minutes[fw]))
    else:
        print(f"| {fw.upper()} | not logged | | | | |")

# ---------- chart ----------
labels = list(loc)
info = {label: (fw, author) for label, fw, author, _ in VERSIONS}
width = 0.8 / len(labels)
fig, ax = plt.subplots(figsize=(11, 5))
for i, label in enumerate(labels):
    fw, author = info[label]
    xs = [k + i * width for k in range(len(TASKS))]
    bars = ax.bar(xs, loc[label], width, label=label, color=COLORS[fw],
                  hatch="//" if author == "llm" else "", edgecolor="white")
    ax.bar_label(bars, fontsize=7, padding=1)
ax.set_xticks([k + (len(labels) - 1) * width / 2 for k in range(len(TASKS))],
              [f"Task {t.upper()}" for t in TASKS])
ax.set_ylabel("Lines of code (non-blank, non-comment)")
ax.set_title("RQ2: lines of code per task (hatched = LLM-generated)")
ax.margins(y=0.15)
ax.legend(ncol=4, fontsize=8, frameon=False)
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout()
out_png = os.path.join(OUT, "rq2_loc_chart.png")
plt.savefig(out_png, dpi=150)
print(f"\nsaved {os.path.relpath(out_csv, ROOT)} and {os.path.relpath(out_png, ROOT)}")