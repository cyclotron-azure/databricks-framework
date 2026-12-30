"""Offline static validation of the ADF Git folder (stdlib only).

Usage:
    python tools/validate_adf.py [ADF_ROOT]

ADF_ROOT defaults to the folder above this script. Exit code 1 if any ERROR.

What it checks (no Azure connection needed):
  * ADF Git layout: known folders, file name == resource name, valid JSON
  * every LinkedService/Dataset/Pipeline/IntegrationRuntime reference resolves
  * dataset and Execute Pipeline parameters: required ones supplied, no unknown ones
  * activity names unique per pipeline; dependsOn targets exist in the same scope
  * expressions: balanced parentheses/quotes; pipeline().parameters.X,
    variables('X'), dataset().X and activity('X') refer to declared items;
    activity('X') is upstream of the activity using it; item() only inside ForEach
  * stored procedures called by pipelines exist in sql/*.sql with matching parameters
  * no inline secrets (passwords, keys, SAS, connection-string credentials)
  * lists remaining <PLACEHOLDER> values as warnings

It does NOT replace ADF Studio "Validate all" or a live debug run.
"""
from __future__ import annotations

import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

FOLDERS = {
    "integrationRuntime": "IntegrationRuntimeReference",
    "linkedService": "LinkedServiceReference",
    "dataset": "DatasetReference",
    "pipeline": "PipelineReference",
    "trigger": None,
}
VALID_DEP_CONDITIONS = {"Succeeded", "Failed", "Skipped", "Completed"}
SECRET_KEYS = {"password", "accountkey", "sasuri", "sastoken", "serviceprincipalkey",
               "encryptedcredential", "clientsecret", "secret", "authkey"}
SECRET_TEXT = re.compile(r"(password|pwd|accountkey|sharedaccesssignature|sig)\s*=\s*[^;<\s]+",
                         re.IGNORECASE)
PLACEHOLDER = re.compile(r"<[A-Z][A-Z0-9_]*>")
PROC_RE = re.compile(
    r"CREATE\s+(?:OR\s+ALTER\s+)?PROC(?:EDURE)?\s+(?:\[?dbo\]?\.)?\[?(\w+)\]?\s*\((.*?)\)\s*AS\b",
    re.IGNORECASE | re.DOTALL)
PROC_PARAM_RE = re.compile(r"@(\w+)\s+[\w]+(?:\s*\([^)]*\))?\s*(=)?", re.IGNORECASE)


@dataclass
class Result:
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    placeholders: dict[str, set[str]] = field(default_factory=dict)

    def err(self, where: str, msg: str) -> None:
        self.errors.append(f"{where}: {msg}")

    def warn(self, where: str, msg: str) -> None:
        self.warnings.append(f"{where}: {msg}")


# --------------------------------------------------------------------------- helpers
def walk(node, path=""):
    """Yield (path, key, value) for every dict entry / list item, recursively."""
    if isinstance(node, dict):
        for k, v in node.items():
            p = f"{path}.{k}" if path else k
            yield p, k, v
            yield from walk(v, p)
    elif isinstance(node, list):
        for i, v in enumerate(node):
            p = f"{path}[{i}]"
            yield p, None, v
            yield from walk(v, p)


def expressions(node):
    """Yield every ADF expression string found in node."""
    for _, _, v in walk(node):
        if isinstance(v, str) and ((v.startswith("@") and not v.startswith("@@")) or "@{" in v):
            yield v


def check_syntax(expr: str) -> str | None:
    depth, in_str, i = 0, False, 0
    body = expr[1:] if expr.startswith("@") and "@{" not in expr else expr
    while i < len(body):
        c = body[i]
        if in_str:
            if c == "'":
                if i + 1 < len(body) and body[i + 1] == "'":
                    i += 1  # escaped quote
                else:
                    in_str = False
        elif c == "'":
            in_str = True
        elif c in "({":
            depth += 1
        elif c in ")}":
            depth -= 1
            if depth < 0:
                return "unbalanced closing bracket"
        i += 1
    if in_str:
        return "unterminated string literal"
    if depth != 0:
        return "unbalanced parentheses/braces"
    return None


def parse_procs(sql_dir: Path) -> dict[str, dict[str, bool]]:
    """{proc_name_lower: {param_lower: has_default}} from sql/*.sql."""
    procs: dict[str, dict[str, bool]] = {}
    for f in sorted(sql_dir.glob("*.sql")):
        text = re.sub(r"--[^\n]*", "", f.read_text(encoding="utf-8"))
        for m in PROC_RE.finditer(text):
            params = {}
            for pm in PROC_PARAM_RE.finditer(m.group(2)):
                params[pm.group(1).lower()] = pm.group(2) is not None
            procs[m.group(1).lower()] = params
    return procs


def proc_name(raw: str) -> str:
    return raw.replace("[", "").replace("]", "").split(".")[-1].lower()


# --------------------------------------------------------------------------- loader
def load(root: Path, res: Result) -> dict[str, dict[str, dict]]:
    resources: dict[str, dict[str, dict]] = {k: {} for k in FOLDERS}
    for folder in FOLDERS:
        d = root / folder
        if not d.is_dir():
            continue
        for f in sorted(d.iterdir()):
            where = f"{folder}/{f.name}"
            if f.suffix.lower() != ".json":
                res.err(where, "non-JSON file inside an ADF resource folder")
                continue
            try:
                data = json.loads(f.read_text(encoding="utf-8-sig"))
            except json.JSONDecodeError as e:
                res.err(where, f"invalid JSON: {e}")
                continue
            name = data.get("name")
            if name != f.stem:
                res.err(where, f"resource name '{name}' must equal file name '{f.stem}' (ADF Git requirement)")
            if not isinstance(data.get("properties"), dict):
                res.err(where, "missing 'properties' object")
                continue
            if folder != "pipeline" and "type" not in data["properties"]:
                res.err(where, "missing properties.type")
            resources[folder][name] = data
            for m in PLACEHOLDER.findall(f.read_text(encoding="utf-8-sig")):
                res.placeholders.setdefault(m, set()).add(where)
    for folder in ("linkedService", "dataset", "pipeline"):
        if not resources[folder]:
            res.err(folder, "no resources found (wrong ADF root folder?)")
    return resources


# --------------------------------------------------------------------------- checks
def check_references(resources, res: Result) -> None:
    kinds = {ref: set(resources[folder]) for folder, ref in FOLDERS.items() if ref}
    for folder, items in resources.items():
        for name, data in items.items():
            for path, _, v in walk(data):
                if isinstance(v, dict) and v.get("type") in kinds and "referenceName" in v:
                    if v["referenceName"] not in kinds[v["type"]]:
                        res.err(f"{folder}/{name}", f"{path}: {v['type']} '{v['referenceName']}' not found")


def check_secrets(root: Path, resources, res: Result) -> None:
    for folder, items in resources.items():
        for name, data in items.items():
            where = f"{folder}/{name}"
            for path, key, v in walk(data):
                if key and key.lower() in SECRET_KEYS:
                    if isinstance(v, str) or (isinstance(v, dict) and v.get("type") == "SecureString"):
                        res.err(where, f"{path}: inline secret - use an AzureKeyVaultSecret reference")
                if isinstance(v, str) and SECRET_TEXT.search(v):
                    res.err(where, f"{path}: looks like an embedded credential")
    for f in sorted((root / "sql").glob("*.sql")):
        text = f.read_text(encoding="utf-8")
        if re.search(r"PASSWORD\s*=\s*N?'", text, re.IGNORECASE):
            res.err(f"sql/{f.name}", "contains a literal password")


def required_params(params: dict) -> set[str]:
    return {k for k, v in params.items() if not (isinstance(v, dict) and "defaultValue" in v)}


def check_param_passing(where, path, supplied, declared, kind, res: Result) -> None:
    supplied = supplied or {}
    for k in supplied:
        if k not in declared:
            res.err(where, f"{path}: passes unknown {kind} parameter '{k}'")
    for k in required_params(declared):
        if k not in supplied:
            res.err(where, f"{path}: required {kind} parameter '{k}' not supplied")


def check_datasets(resources, res: Result) -> None:
    for name, ds in resources["dataset"].items():
        declared = ds["properties"].get("parameters", {})
        for e in expressions(ds):
            for p in re.findall(r"dataset\(\)\.(\w+)", e):
                if p not in declared:
                    res.err(f"dataset/{name}", f"expression uses undeclared dataset().{p}")
            if (err := check_syntax(e)):
                res.err(f"dataset/{name}", f"{err}: {e}")


def iter_scopes(activities, parent_chain):
    """Yield (activity, sibling_list, parent_chain, inside_foreach)."""
    for a in activities:
        yield a, activities, parent_chain
        tp = a.get("typeProperties", {})
        children = []
        if a.get("type") in ("ForEach", "Until"):
            children.append(tp.get("activities", []))
        if a.get("type") == "IfCondition":
            children += [tp.get("ifTrueActivities", []), tp.get("ifFalseActivities", [])]
        if a.get("type") == "Switch":
            children += [c.get("activities", []) for c in tp.get("cases", [])]
            children.append(tp.get("defaultActivities", []))
        for ch in children:
            yield from iter_scopes(ch, parent_chain + [(a, activities)])


def upstream(act, siblings) -> set[str]:
    by_name = {a["name"]: a for a in siblings}
    seen, stack = set(), [d["activity"] for d in act.get("dependsOn", [])]
    while stack:
        n = stack.pop()
        if n in seen or n not in by_name:
            continue
        seen.add(n)
        stack += [d["activity"] for d in by_name[n].get("dependsOn", [])]
    return seen


def check_pipelines(resources, procs, res: Result) -> None:
    datasets = resources["dataset"]
    pipelines = resources["pipeline"]
    for pname, pl in pipelines.items():
        where = f"pipeline/{pname}"
        props = pl["properties"]
        params = props.get("parameters", {})
        variables = props.get("variables", {})
        acts = props.get("activities", [])
        if not acts:
            res.err(where, "pipeline has no activities")
        all_entries = list(iter_scopes(acts, []))
        names = [a["name"] for a, _, _ in all_entries]
        for n in {n for n in names if names.count(n) > 1}:
            res.err(where, f"activity name '{n}' is not unique within the pipeline")
        for e in expressions(props.get("parameters", {})):
            if (err := check_syntax(e)):
                res.err(where, f"{err}: {e}")

        for act, siblings, chain in all_entries:
            aw = f"{where}/{act['name']}"
            sib_names = {s["name"] for s in siblings}
            for dep in act.get("dependsOn", []):
                if dep.get("activity") not in sib_names:
                    res.err(aw, f"dependsOn '{dep.get('activity')}' is not a sibling activity")
                bad = set(dep.get("dependencyConditions", [])) - VALID_DEP_CONDITIONS
                if bad:
                    res.err(aw, f"invalid dependencyConditions {sorted(bad)}")

            # activities visible to this one: own upstream + upstream of every enclosing container
            visible = upstream(act, siblings)
            for container, container_sibs in chain:
                visible |= upstream(container, container_sibs)
            in_foreach = any(c.get("type") == "ForEach" for c, _ in chain)

            own = {k: v for k, v in act.items()
                   if k not in ("dependsOn",) and not (k == "typeProperties" and act.get("type") in
                                                      ("ForEach", "IfCondition", "Until", "Switch"))}
            # container's own expressions (items / expression) are checked too
            if act.get("type") in ("ForEach", "IfCondition", "Until", "Switch"):
                tp = act.get("typeProperties", {})
                own["typeProperties"] = {k: v for k, v in tp.items()
                                         if k in ("items", "expression", "on", "batchCount", "isSequential")}
            for e in expressions(own):
                if (err := check_syntax(e)):
                    res.err(aw, f"{err}: {e}")
                for p in re.findall(r"pipeline\(\)\.parameters\.(\w+)", e):
                    if p not in params:
                        res.err(aw, f"undeclared pipeline parameter '{p}' in {e}")
                for v in re.findall(r"variables\('([^']+)'\)", e):
                    if v not in variables:
                        res.err(aw, f"undeclared variable '{v}'")
                for ref in re.findall(r"activity\('([^']+)'\)", e):
                    if ref not in names:
                        res.err(aw, f"activity('{ref}') does not exist")
                    elif ref not in visible:
                        res.err(aw, f"activity('{ref}') is not upstream of this activity (no dependsOn path)")
                if "item()" in e and not in_foreach and act.get("type") != "ForEach":
                    res.err(aw, "item() used outside a ForEach")

            t = act.get("type")
            tp = act.get("typeProperties", {})
            # dataset parameter passing (Copy inputs/outputs, Lookup dataset, etc.)
            refs = list(act.get("inputs", [])) + list(act.get("outputs", []))
            if isinstance(tp.get("dataset"), dict):
                refs.append(tp["dataset"])
            for r in refs:
                ds = datasets.get(r.get("referenceName"))
                if ds:
                    check_param_passing(aw, r["referenceName"], r.get("parameters"),
                                        ds["properties"].get("parameters", {}), "dataset", res)
            if t == "ExecutePipeline":
                child = pipelines.get(tp.get("pipeline", {}).get("referenceName"))
                if child:
                    check_param_passing(aw, child["name"], tp.get("parameters"),
                                        child["properties"].get("parameters", {}), "pipeline", res)
                if tp.get("waitOnCompletion") is not True:
                    res.warn(aw, "waitOnCompletion is not true - master will not see child failures")
            if t == "ForEach":
                bc = tp.get("batchCount")
                if bc is not None and not (1 <= bc <= 50):
                    res.err(aw, "batchCount must be 1..50")
            if t == "Fail":
                if not tp.get("message") or not tp.get("errorCode"):
                    res.err(aw, "Fail activity needs message and errorCode")
            if t == "Copy" and act.get("policy", {}).get("timeout") is None:
                res.warn(aw, "Copy activity has no explicit timeout")

            # stored procedure contracts
            call = None
            if t == "SqlServerStoredProcedure":
                call = (tp.get("storedProcedureName"), tp.get("storedProcedureParameters", {}))
            src = tp.get("source", {}) if isinstance(tp.get("source"), dict) else {}
            if src.get("sqlReaderStoredProcedureName"):
                call = (src["sqlReaderStoredProcedureName"], src.get("storedProcedureParameters", {}))
            if call:
                pn = proc_name(call[0])
                if pn not in procs:
                    res.err(aw, f"stored procedure '{call[0]}' not defined in sql/*.sql")
                else:
                    declared = procs[pn]
                    supplied = {k.lower() for k in call[1]}
                    for k in supplied - set(declared):
                        res.err(aw, f"'{call[0]}' has no parameter @{k}")
                    for k, has_default in declared.items():
                        if not has_default and k not in supplied:
                            res.err(aw, f"'{call[0]}' required parameter @{k} not supplied")


def check_sql(root: Path, res: Result) -> None:
    sql_dir = root / "sql"
    defined = parse_procs(sql_dir)
    for f in sorted(sql_dir.glob("*.sql")):
        text = re.sub(r"--[^\n]*", "", f.read_text(encoding="utf-8"))
        for m in re.finditer(r"OBJECT::dbo\.(usp_\w+)", text):
            if m.group(1).lower() not in defined:
                res.err(f"sql/{f.name}", f"GRANT on undefined procedure {m.group(1)}")
        if text.count("(") != text.count(")"):
            res.err(f"sql/{f.name}", "unbalanced parentheses")
        block_text = re.sub(r"\bBEGIN\s+TRAN(?:SACTION)?\b", "", text, flags=re.I)
        if len(re.findall(r"\bBEGIN\b", block_text, re.I)) != len(re.findall(r"\bEND\b", block_text, re.I)):
            res.err(f"sql/{f.name}", "BEGIN/END count mismatch")


def validate(root: Path) -> Result:
    res = Result()
    resources = load(root, res)
    check_references(resources, res)
    check_secrets(root, resources, res)
    check_datasets(resources, res)
    check_pipelines(resources, parse_procs(root / "sql"), res)
    check_sql(root, res)
    return res


def main(argv: list[str]) -> int:
    root = Path(argv[1]) if len(argv) > 1 else Path(__file__).resolve().parents[1]
    res = validate(root)
    counts = {k: len(list((root / k).glob("*.json"))) for k in FOLDERS if (root / k).is_dir()}
    print(f"ADF root: {root}")
    print("Resources: " + ", ".join(f"{k}={v}" for k, v in counts.items()))
    for w in res.warnings:
        print(f"WARNING  {w}")
    for e in res.errors:
        print(f"ERROR    {e}")
    if res.placeholders:
        print("\nPlaceholders still to configure (expected until environment values are known):")
        for ph, files in sorted(res.placeholders.items()):
            print(f"  {ph:<36} {', '.join(sorted(files))}")
    print(f"\n{len(res.errors)} error(s), {len(res.warnings)} warning(s)")
    return 1 if res.errors else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
