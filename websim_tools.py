#!/usr/bin/env python3
"""
websim_tools.py — download, edit and live-sync Websim projects.

One tool, two transports:

  * DOWNLOAD (public projects, no Relay key): the project's own asset list
        GET https://api.websim.com/api/v1/projects/{id}/revisions/{v}/assets
    returns [{"path": ..., "bucket_key": ..., "size": ...}, ...]; each file's
    bytes are served from https://project-assets.websim.com/{bucket_key}.
    This is deliberately NOT the Relay /assets proxy (which can serve a
    stand-in page for index.html).

  * EVERYTHING ELSE (create/draft/upload/delete/finalize/publish/DB/experiment):
    the owner's Relay management API, which forwards to Websim API v1 with the
    saved login. Base URL + X-Relay-Key come from RELAY_TOKEN (see .env.example).

Every request sends an explicit User-Agent (relay-listener/1.0) — see
relay-notes.md for the full rule set, endpoints and write-safety protocol.

Setup:  cp .env.example .env   # paste your Relay agent key into .env
        (RELAY_TOKEN env var also works; --token-file PATH overrides)

Examples:
    # download a public project (slug / .on URL / id[:version])
    python3 websim_tools.py download https://websim.com/@Trey6383/best-websim-roblox
    python3 websim_tools.py download kl72c7t2gtkvvtdb2hmx:204 --timing

    # compare local files against a published version (read-only, no Relay key):
    # exact mode HEADs the CDN for same-size files and compares ETag MD5s;
    # --fast skips HEADs and relies on size + the recorded state manifest.
    # (exit 0 = identical, 1 = differences found, 2 = error)
    python3 websim_tools.py compare kl72c7t2gtkvvtdb2hmx 204 --dir ./localdir
    python3 websim_tools.py compare kl72c7t2gtkvvtdb2hmx --fast --json index.html app.js
    python3 websim_tools.py compare kl72c7t2gtkvvtdb2hmx 204 --write-manifest

    # Relay management
    python3 websim_tools.py status [--verify]
    python3 websim_tools.py me
    python3 websim_tools.py projects [--user Trey6383]
    python3 websim_tools.py info kl72c7t2gtkvvtdb2hmx
    python3 websim_tools.py revisions kl72c7t2gtkvvtdb2hmx
    python3 websim_tools.py create --title "my thing"            # public project + draft
    python3 websim_tools.py draft kl72c7t2gtkvvtdb2hmx --parent 204
    python3 websim_tools.py assets kl72c7t2gtkvvtdb2hmx 205
    python3 websim_tools.py upload kl72c7t2gtkvvtdb2hmx 205 ./localdir
    python3 websim_tools.py push kl72c7t2gtkvvtdb2hmx 205 ./localdir   # sync changed only
    python3 websim_tools.py watch kl72c7t2gtkvvtdb2hmx 205 ./localdir  # live: push on save
    python3 websim_tools.py watch kl72c7t2gtkvvtdb2hmx --draft --parent 204 ./localdir
    python3 websim_tools.py delete-file kl72c7t2gtkvvtdb2hmx 205 engine/old.js
    python3 websim_tools.py finalize kl72c7t2gtkvvtdb2hmx 205     # only when asked
    python3 websim_tools.py publish kl72c7t2gtkvvtdb2hmx 205       # only when asked
    python3 websim_tools.py db kl72c7t2gtkvvtdb2hmx "SELECT ..." [--param VAL ...]
    python3 websim_tools.py experiment kl72c7t2gtkvvtdb2hmx [start|stop|stats]

    # scaffold a new project locally (index.html + app.js + style.css + server.js)
    python3 websim_tools.py init ./my-app

Standard library only. Python 3.9+.
"""
import argparse, concurrent.futures, fnmatch, hashlib, json, mimetypes, os, re, sys, time
import urllib.error, urllib.parse, urllib.request, uuid

UA = "relay-listener/1.0"
RELAY_HOST = "g1s6b0rsy6wnqpz7r8po.c.websim.com"
RELAY = f"https://{RELAY_HOST}/api/relay"
API = "https://api.websim.com/api/v1"          # direct public API (downloads only)
BUCKET = "https://project-assets.websim.com"   # file bytes for downloads
MAX_BODY = 8 * 1024 * 1024                      # Relay write cap incl. multipart overhead
BATCH_LIMIT = 7 * 1024 * 1024                   # stay safely under it
STATE_FILE = ".websim-tools-state.json"
SKIP_NAMES = {".git", "node_modules", "__pycache__", ".env", STATE_FILE,
              "relay-notes.md", ".websim-tools-state.json"}

# ---------------------------------------------------------------- config / io

def load_dotenv(path=".env"):
    """Tiny .env loader (KEY=value). Never overrides real env vars."""
    if not os.path.isfile(path):
        return
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))

def relay_key(token_file=None):
    load_dotenv()
    if token_file:
        txt = open(token_file, encoding="utf-8").read().strip()
        return txt.splitlines()[-1].strip() if txt else ""
    return os.environ.get("RELAY_TOKEN", "").strip()

def fmt_bytes(n):
    n = float(n or 0)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or unit == "GiB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024

def now_str():
    return time.strftime("%H:%M:%S")

def read_body(resp):
    raw = resp.read()
    try:
        return json.loads(raw.decode("utf-8")), raw
    except Exception:
        return raw.decode("utf-8", "ignore"), raw

# ---------------------------------------------------------------- http layer

class HttpError(Exception):
    def __init__(self, status, body, headers=None, url=""):
        self.status, self.body, self.headers, self.url = status, body, headers or {}, url
        super().__init__(f"HTTP {status} from {url}: {str(body)[:400]}")

def _request(method, url, headers=None, data=None, timeout=60):
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"User-Agent": UA, **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body, raw = read_body(r)
            return r.status, dict(r.headers), body, raw
    except urllib.error.HTTPError as e:
        body, _ = read_body(e)
        raise HttpError(e.code, body, dict(e.headers or {}), url) from None

def get_json(url, timeout=60, headers=None):
    t0 = time.time()
    _, _, body, _ = _request("GET", url, headers=headers, timeout=timeout)
    return body, time.time() - t0

def public_get(url, timeout=60):
    """Websim public fetch (no Relay key)."""
    return get_json(url, timeout=timeout)

class Relay:
    """Thin client for the Relay management API (/api/relay/rest/...)."""
    def __init__(self, key):
        self.key = key

    def call(self, method, path, query=None, json_body=None, form=None, raw=None,
             content_type=None, extra_headers=None, timeout=60):
        """path is relative to /api/relay/rest (leading slash optional)."""
        url = f"{RELAY}/rest/{path.lstrip('/')}"
        if query:
            url += "?" + urllib.parse.urlencode(query, doseq=True)
        headers = {"X-Relay-Key": self.key}
        if extra_headers:
            headers.update(extra_headers)
        data = None
        if form is not None:                       # (fields, files) multipart
            data, ct = encode_multipart(*form)
            headers["Content-Type"] = ct
        elif raw is not None:
            data = raw
            if content_type:
                headers["Content-Type"] = content_type
        elif json_body is not None:
            data = json.dumps(json_body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        status, hdrs, body, _raw = _request(method, url, headers=headers, data=data, timeout=timeout)
        return status, hdrs, body

    def status(self, verify=False):
        _, _, body, _ = _request("GET", f"{RELAY}/status" + ("?verify=1" if verify else ""),
                                 headers={"X-Relay-Key": self.key}, timeout=30)
        return body

    def get(self, path, **kw):    return self.call("GET", path, **kw)
    def post(self, path, **kw):   return self.call("POST", path, **kw)
    def patch(self, path, **kw):  return self.call("PATCH", path, **kw)
    def delete(self, path, **kw): return self.call("DELETE", path, **kw)

def encode_multipart(fields, files):
    """fields: [(name, str)], files: [(name, filename, bytes, ctype)] -> (bytes, ctype)."""
    boundary = "----websimtools" + uuid.uuid4().hex
    out = bytearray()
    for name, value in fields:
        out += f"--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n".encode()
    for name, filename, data, ctype in files:
        out += (f"--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"; "
                f"filename=\"{filename}\"\r\nContent-Type: {ctype or 'application/octet-stream'}\r\n\r\n").encode()
        out += data + b"\r\n"
    out += f"--{boundary}--\r\n".encode()
    return bytes(out), f"multipart/form-data; boundary={boundary}"

def idem_key(prefix="wt"):
    return f"{prefix}-{int(time.time()*1000)}-{uuid.uuid4().hex[:12]}"

def require_relay(token_file=None):
    key = relay_key(token_file)
    if not key:
        raise SystemExit("No Relay key found. Copy .env.example to .env and paste your key "
                         "(RELAY_TOKEN=...), or export RELAY_TOKEN. See .env.example.")
    return Relay(key)

def relay_or_guess_key(args):
    return require_relay(getattr(args, "token_file", None))

# ------------------------------------------------- project resolution (public)

def resolve(target):
    """Return (project_id, version_or_None, label) from slug URL / .on URL / id[:v]."""
    target = target.strip()
    m = re.fullmatch(r"([A-Za-z0-9_\-]+)(?::(\d+))?", target)
    if m and "://" not in target:
        return m.group(1), int(m.group(2)) if m.group(2) else None, m.group(1)
    u = urllib.parse.urlparse(target)
    host = (u.hostname or "").lower()
    path = u.path.strip("/")
    if host == "websim.com":
        seg = [s for s in path.split("/") if s]
        if seg[:1] == ["p"] and len(seg) in (2, 3):
            return seg[1], int(seg[2]) if len(seg) == 3 else None, seg[1]
        if len(seg) == 2 and seg[0].startswith("@"):
            data_url = f"https://websim.com/{path}.data"
            txt, _ = public_get_raw(data_url, headers={"Accept": "text/x-turbo"})
            mid = re.search(r'"id","([A-Za-z0-9_\-]{8,})"', txt)
            ver = re.search(r'"current_version",(\d+)', txt)
            if not mid:
                raise SystemExit(f"could not find project id in {data_url}")
            return mid.group(1), int(ver.group(1)) if ver else None, seg[1]
        raise SystemExit(f"don't understand websim.com path: /{path}")
    if host.endswith(".on.websim.com"):
        label = host[:-len(".on.websim.com")]
        txt, _ = public_get_raw(f"https://{host}/")
        mid = re.search(r'"project_id":"([^"]+)"', txt)
        ver = re.search(r'"project_version":(\d+)', txt)
        if not mid:
            raise SystemExit(f"could not find project_id in https://{host}/")
        return mid.group(1), int(ver.group(1)) if ver else None, label
    if host.endswith(".c.websim.com"):
        pid = host[:-len(".c.websim.com")]
        return pid, None, pid
    raise SystemExit(f"unsupported target: {target}")

def public_get_raw(url, headers=None, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "ignore"), r.headers.get_content_type()

def latest_version(pid):
    data, _ = public_get(f"{API}/projects/{pid}")
    rev = data.get("project_revision") or {}
    if "version" not in rev:
        raise SystemExit(f"{API}/projects/{pid} returned no project_revision.version")
    return int(rev["version"])

def fetch_public_assets(pid, version):
    data, dt = public_get(f"{API}/projects/{pid}/revisions/{version}/assets")
    return data["assets"], dt

# ---------------------------------------------------------------- compare

def file_md5(path, chunk=1 << 20):
    """Streaming MD5 of a file's raw bytes (never loads it whole into memory)."""
    h = hashlib.md5()
    with open(path, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()

def norm_rel(p):
    """Normalize to a forward-slash relative path (strip ./ and leading /)."""
    p = (p or "").replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p.strip("/")

def bucket_head_md5(bucket_key, timeout=30):
    """MD5 of the bucket object from its ETag, or None if unusable/failed.

    The CDN serves plain files with ETag = content MD5. Multipart objects
    (very large files) carry ETag "<md5>-<parts>", which is NOT a content
    hash — those return None so callers fall back to a size verdict.
    """
    if not bucket_key:
        return None
    url = f"{BUCKET}/{bucket_key.lstrip('/')}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA}, method="HEAD")
        with urllib.request.urlopen(req, timeout=timeout) as r:
            etag = (r.headers.get("ETag") or "").strip().strip('"').strip()
    except Exception:
        return None
    etag = etag.split("-", 1)[0].strip().lower()   # drop multipart "-N" suffix
    if etag and "-" not in etag and all(c in "0123456789abcdef" for c in etag) \
            and len(etag) == 32:
        return etag
    return None

def scan_compare_local(root, paths=None):
    """{relpath: abspath} for the files to compare under root.

    paths=None -> whole folder (same exclusions as scan_local: SKIP_NAMES
    dirs/files and *.part). paths given -> each entry may be a file or a
    directory under root (dirs expand recursively with the same exclusions);
    a file path that does not exist is still returned (mapped to its would-be
    location) so the caller can classify it as missing_local. Raises
    SystemExit listing any path that escapes root or is a skipped name.
    """
    root = os.path.abspath(root)
    out = {}
    if paths is None:
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = sorted(d for d in dirnames if d not in SKIP_NAMES)
            for fn in sorted(filenames):
                if fn in SKIP_NAMES or fn.endswith(".part"):
                    continue
                full = os.path.join(dirpath, fn)
                rel = os.path.relpath(full, root).replace(os.sep, "/")
                out[rel] = full
        return out
    for raw in paths:
        p = norm_rel(raw)
        if not p:
            raise SystemExit(f"empty path argument: {raw!r}")
        parts = p.split("/")
        if any(seg == ".." for seg in parts):
            raise SystemExit(f"path escapes --dir: {raw}")
        if any(seg in SKIP_NAMES for seg in parts) or p.endswith(".part"):
            raise SystemExit(f"path is excluded by websim-tools rules: {raw}")
        full = os.path.join(root, *parts)
        if os.path.isdir(full):
            for dirpath, dirnames, filenames in os.walk(full):
                dirnames[:] = sorted(d for d in dirnames if d not in SKIP_NAMES)
                for fn in sorted(filenames):
                    if fn in SKIP_NAMES or fn.endswith(".part"):
                        continue
                    f2 = os.path.join(dirpath, fn)
                    rel = os.path.relpath(f2, root).replace(os.sep, "/")
                    out[rel] = f2
        else:
            out[p] = full
    return out

def compare_project(pid, version=None, local_dir=None, paths=None, exact=True,
                    workers=16, manifest=None):
    """Compare local files to a published revision WITHOUT downloading them.

    Read-only and keyless: uses the public assets listing plus (exact mode)
    HEADs on the bucket CDN. Returns a dict:
      {project_id, version, identical, same, differs, missing_local,
       missing_remote, unknown, details}
    details[path] = {local_size, remote_size, local_md5, remote_etag_md5,
                     remote_bucket_key, remote_updated_at, verdict, reason}
    verdict is one of same|differs|missing_local|missing_remote|unknown.
    `unknown` only occurs in fast mode (same size, no manifest md5) or when
    an exact HEAD fails / is a multipart ETag. Raises SystemExit on error.
    """
    local_dir = local_dir or "."
    if not os.path.isdir(local_dir):
        raise SystemExit(f"--dir is not a directory: {local_dir}")
    if manifest is None:
        manifest = load_local_state(os.path.abspath(local_dir)).get("paths") or {}
    if version is None:
        version = latest_version(pid)
    try:
        assets, _ = fetch_public_assets(pid, version)
    except Exception as e:
        raise SystemExit(f"cannot list assets for {pid} @ v{version}: {e}") from None
    remote = {}
    for a in assets:
        if a.get("path") not in remote:      # first record wins (like plan_uploads)
            remote[a["path"]] = a
    local = scan_compare_local(local_dir, paths)
    # An empty selection is an error ONLY when the user picked files/dirs
    # explicitly or the remote is empty too. Whole-dir against a non-empty
    # revision just means every remote file is missing_local.
    if not local and (paths is not None or not remote):
        raise SystemExit("empty selection — no local files to compare")
    root = os.path.abspath(local_dir)
    result = {"project_id": pid, "version": version, "identical": False,
              "same": [], "differs": [], "missing_local": [], "missing_remote": [],
              "unknown": [], "details": {}}
    details = result["details"]
    if paths is None:
        # whole-dir: remote paths with no local file are missing_local too
        for path in sorted(remote):
            if path not in local:
                a = remote[path]
                details[path] = {"local_size": None, "remote_size": a.get("size"),
                                 "local_md5": None, "remote_etag_md5": None,
                                 "remote_bucket_key": a.get("bucket_key"),
                                 "remote_updated_at": a.get("updated_at"),
                                 "verdict": "missing_local", "reason": "missing-local"}
                result["missing_local"].append(path)
    need_head = []                            # (path, asset) same-size, exact mode
    for path in sorted(local):
        full = local[path]
        asset = remote.get(path)
        if asset is None:
            md5 = None; size = None
            if os.path.isfile(full):
                try:
                    size = os.path.getsize(full); md5 = file_md5(full)
                except OSError:
                    pass
            details[path] = {"local_size": size, "remote_size": None,
                             "local_md5": md5, "remote_etag_md5": None,
                             "remote_bucket_key": None, "remote_updated_at": None,
                             "verdict": "missing_remote", "reason": "missing-remote"}
            result["missing_remote"].append(path)
            continue
        if not os.path.isfile(full):
            details[path] = {"local_size": None, "remote_size": asset.get("size"),
                             "local_md5": None, "remote_etag_md5": None,
                             "remote_bucket_key": asset.get("bucket_key"),
                             "remote_updated_at": asset.get("updated_at"),
                             "verdict": "missing_local", "reason": "missing-local"}
            result["missing_local"].append(path)
            continue
        size = os.path.getsize(full)
        rsize = asset.get("size")
        md5 = None
        if exact or asset.get("bucket_key"):
            try:
                md5 = file_md5(full)
            except OSError as e:
                raise SystemExit(f"cannot read {path}: {e}") from None
        d = {"local_size": size, "remote_size": rsize, "local_md5": md5,
             "remote_etag_md5": None, "remote_bucket_key": asset.get("bucket_key"),
             "remote_updated_at": asset.get("updated_at"),
             "verdict": None, "reason": None}
        details[path] = d
        if rsize is not None and size != rsize:
            d["verdict"] = "differs"; d["reason"] = "size differs"
            result["differs"].append(path)
        elif exact:
            need_head.append((path, asset))   # verdict decided after HEADs
        else:
            seen = manifest.get(path)
            if isinstance(seen, dict) and seen.get("md5"):
                same_bucket = seen.get("bucket_key") in (None, asset.get("bucket_key"))
                if same_bucket and md5 == str(seen["md5"]).lower():
                    d["verdict"] = "same"; d["reason"] = "manifest md5 match"
                    result["same"].append(path)
                elif same_bucket:
                    d["verdict"] = "differs"; d["reason"] = "content differs (manifest md5)"
                    result["differs"].append(path)
                else:
                    d["verdict"] = "unknown"; d["reason"] = "unknown-size-match"
                    result["unknown"].append(path)
            else:
                d["verdict"] = "unknown"; d["reason"] = "unknown-size-match"
                result["unknown"].append(path)
    # HEADs for same-size files (exact mode), concurrently like `download`.
    if need_head:
        def _head(item):
            p, a = item
            return p, bucket_head_md5(a.get("bucket_key"))
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
            for p, etag_md5 in ex.map(_head, need_head):
                d = details[p]
                if etag_md5 is None:
                    d["verdict"] = "unknown"; d["reason"] = "unknown-size-match (etag unavailable)"
                    result["unknown"].append(p)
                elif d["local_md5"] == etag_md5:
                    d["remote_etag_md5"] = etag_md5
                    d["verdict"] = "same"; d["reason"] = "etag match"
                    result["same"].append(p)
                else:
                    d["remote_etag_md5"] = etag_md5
                    d["verdict"] = "differs"; d["reason"] = "content differs (etag)"
                    result["differs"].append(p)
    for doc in result["same"], result["unknown"]:
        doc.sort()
    result["identical"] = not (result["differs"] or result["missing_local"]
                               or result["missing_remote"] or result["unknown"])
    result["checked"] = len(details)
    result["exact"] = bool(exact)
    return result

def write_compare_manifest(local_dir, result):
    """Persist bucket_key/updated_at/size/md5 per remote file into the state
    file so future `compare --fast` runs need zero extra requests. The md5
    recorded is the remote content md5 when we have it (exact ETag), else the
    local md5 for verified-same files; differing files are recorded with the
    remote identity but md5=None so fast mode never trusts them blindly."""
    paths = {}
    for path, d in result["details"].items():
        if d.get("remote_bucket_key") is None and d.get("remote_size") is None \
                and path not in result["missing_local"]:
            continue                      # local-only: nothing remote to record
        md5 = d.get("remote_etag_md5")
        if md5 is None and d.get("verdict") == "same":
            md5 = d.get("local_md5")
        paths[path] = {"size": d.get("remote_size"),
                       "bucket_key": d.get("remote_bucket_key"),
                       "updated_at": d.get("remote_updated_at"), "md5": md5}
    merge_local_state(os.path.abspath(local_dir), paths)

def cmd_compare(args):
    pid = args.project_id
    # A bare project id may carry ":version" (like `download`); a numeric
    # positional after it is the version (see parsing note in main()).
    if ":" in pid:
        head, _, tail = pid.partition(":")
        if tail.isdigit():
            if args.version is None:
                args.version = int(tail)
            pid = head
    try:
        result = compare_project(pid, args.version, args.dir, args.files or None,
                                 exact=not args.fast, workers=args.workers)
    except SystemExit as e:
        print(f"compare: error: {e}", file=sys.stderr)
        sys.exit(2)
    if args.write_manifest:
        write_compare_manifest(args.dir, result)
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        mode = "exact (etag)" if result["exact"] else "fast (size+manifest)"
        diff = len(result["differs"]); ml = len(result["missing_local"])
        mr = len(result["missing_remote"]); un = len(result["unknown"])
        print(f"{pid} @ v{result['version']} vs {args.dir}: {result['checked']} file(s) compared [{mode}]")
        print(f"  same {len(result['same'])} | differs {diff} | missing_local {ml} | "
              f"missing_remote {mr} | unknown {un}")
        reasons = {"size differs": "size differs", "content differs (etag)": "content differs (etag)"}
        for p in sorted(result["differs"]):
            d = result["details"][p]
            print(f"  DIFFERS {p}  [{reasons.get(d['reason'], d['reason'])}] "
                  f"local {d['local_size']}B vs remote {d['remote_size']}B")
        for p in sorted(result["missing_local"]):
            print(f"  MISSING-LOCAL {p}")
        for p in sorted(result["missing_remote"]):
            print(f"  MISSING-REMOTE {p}")
        for p in sorted(result["unknown"]):
            d = result["details"][p]
            print(f"  UNKNOWN {p}  [unknown-size-match] size {d['local_size']}B == remote "
                  f"{d['remote_size']}B (run exact mode or --write-manifest)")
        print(f"identical: {'yes' if result['identical'] else 'no'}")
    sys.exit(0 if result["identical"] else 1)

# ---------------------------------------------------------------- download

def download_one(asset, outdir, retries=3):
    path, key = asset["path"], asset.get("bucket_key")
    dest = os.path.join(outdir, *path.split("/"))
    expected = asset.get("size")
    if expected is not None and os.path.isfile(dest) and os.path.getsize(dest) == expected:
        return {"path": path, "status": "skipped(size-ok)", "bytes": os.path.getsize(dest), "seconds": 0.0}
    if not key:
        return {"path": path, "status": "no bucket_key in listing", "bytes": 0, "seconds": 0.0}
    url = f"{BUCKET}/{key}"
    for attempt in range(1, retries + 1):
        t0 = time.time()
        try:
            os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
            tmp = dest + ".part"
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=120) as r, open(tmp, "wb") as f:
                while True:
                    chunk = r.read(1 << 20)
                    if not chunk:
                        break
                    f.write(chunk)
            os.replace(tmp, dest)
            n, dt = os.path.getsize(dest), time.time() - t0
            if expected is not None and n != expected:
                if attempt < retries:
                    continue
                return {"path": path, "status": f"size-mismatch got {n} expected {expected}", "bytes": n, "seconds": dt}
            return {"path": path, "status": "ok", "bytes": n, "seconds": dt}
        except Exception as e:
            if attempt == retries:
                return {"path": path, "status": f"error: {e}", "bytes": 0, "seconds": time.time() - t0}
            time.sleep(0.5 * attempt)

def cmd_download(args):
    t_start = time.time()
    pid, version, label = resolve(args.target)
    if version is None:
        version = latest_version(pid)
    outdir = args.out or f"./{label}-v{version}"
    assets, list_dt = fetch_public_assets(pid, version)
    assets = [a for a in assets if
              (not args.include or any(fnmatch.fnmatch(a["path"], p) for p in args.include)) and
              not any(fnmatch.fnmatch(a["path"], p) for p in args.exclude)]
    total = sum(a.get("size") or 0 for a in assets)
    print(f"project {pid} @ v{version}: {len(assets)} assets, {fmt_bytes(total)} total "
          f"(asset list in {list_dt:.2f}s)")
    print(f"-> {outdir}" + ("  [dry-run]" if args.dry_run else ""))
    if args.dry_run:
        for a in sorted(assets, key=lambda a: -(a.get("size") or 0))[:15]:
            print(f"  {a.get('size', 0):>10}  {a['path']}")
        print(f"  ... ({len(assets)} files)")
        return
    os.makedirs(outdir, exist_ok=True)
    results, done = [], 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {ex.submit(download_one, a, outdir): a for a in assets}
        for fut in concurrent.futures.as_completed(futs):
            results.append(fut.result()); done += 1
            if done % 200 == 0 or done == len(assets):
                got = sum(x["bytes"] for x in results); el = time.time() - t_start
                print(f"  {done}/{len(assets)} files, {fmt_bytes(got)} in {el:.1f}s "
                      f"({fmt_bytes(got / el) if el else 0}/s wall)", flush=True)
    wall = time.time() - t_start
    got = sum(r["bytes"] for r in results if r["status"] == "ok")
    per = sum(r["seconds"] for r in results if r["status"] == "ok")
    errs = [r for r in results if r["status"] not in ("ok", "skipped(size-ok)")]
    print(f"\nDONE {len(results)} files -> {outdir}")
    print(f"  downloaded {fmt_bytes(got)} | per-file sum {per:.2f}s | wall {wall:.2f}s "
          f"(list {list_dt:.2f}s, {args.workers} workers)")
    for r in errs[:20]:
        print(f"  ! {r['status']}  {r['path']}")
    if not errs:
        print("  all files OK")
    if args.timing:
        print("\nslowest files:")
        for r in sorted(results, key=lambda r: -r["seconds"])[:15]:
            print(f"  {r['seconds']:6.2f}s  {fmt_bytes(r['bytes']):>10}  {r['path']}")
        print("\nlargest files:")
        for r in sorted(results, key=lambda r: -r["bytes"])[:15]:
            print(f"  {fmt_bytes(r['bytes']):>10}  {r['seconds']:6.2f}s  {r['path']}")
    # seed local state so `watch`/`push` right after a download don't re-upload everything
    save_local_state(outdir, assets)

# ---------------------------------------------------------------- relay reads

def unwrap_project(body):
    """Project metadata may be nested under 'project'; never dump token fields."""
    p = body.get("project", body) if isinstance(body, dict) else body
    return p if isinstance(p, dict) else {}

def revisions_of(body):
    """Extract genuine revision objects from cursor edges / page-info records."""
    out = []
    items = body.get("revisions", body) if isinstance(body, dict) else []
    if isinstance(items, dict):
        items = items.get("data", [])
    for it in items or []:
        if not isinstance(it, dict):
            continue
        rev = it.get("project_revision") or it
        if isinstance(rev, dict) and "version" in rev:
            out.append(rev)
    return out

def cmd_status(args):
    r = require_relay(args.token_file)
    print(json.dumps(r.status(verify=args.verify), indent=2))

def cmd_me(args):
    r = require_relay(args.token_file)
    _, _, body = r.get("user")
    print(json.dumps(body, indent=2)[:4000])

def cmd_projects(args):
    r = require_relay(args.token_file)
    if args.user:
        _, _, body = r.get(f"users/{urllib.parse.quote(args.user, safe='')}/projects")
    else:
        _, _, body = r.get("user/projects")
    items = body.get("projects") or body.get("data") or body
    if isinstance(items, dict):
        items = items.get("data", [])
    for p in items or []:
        if isinstance(p, dict):
            print(f"{p.get('id')}  v{p.get('current_version')}  {p.get('visibility', '?')}  "
                  f"{p.get('title') or p.get('slug') or ''}")
    if not items:
        print(json.dumps(body, indent=2)[:2000])

def cmd_info(args):
    r = require_relay(args.token_file)
    _, _, body = r.get(f"projects/{args.project_id}")
    p = unwrap_project(body)
    rev = body.get("project_revision") if isinstance(body, dict) else None
    print(f"id:            {p.get('id')}")
    print(f"title:         {p.get('title')}")
    print(f"slug:          {p.get('slug')}")
    print(f"visibility:    {p.get('visibility')}")
    print(f"current_version: {p.get('current_version')}")
    if rev:
        print(f"revision[ver]: {rev.get('version')}  draft={rev.get('draft')}  id={rev.get('id')}")
    print(f"keys: {sorted(body.keys()) if isinstance(body, dict) else type(body)}")

def cmd_revisions(args):
    r = require_relay(args.token_file)
    path = f"projects/{args.project_id}/revisions"
    seen = set()
    while True:
        _, hdrs, body = r.get(path, query={"after": args.after} if args.after else None)
        revs = revisions_of(body)
        for rev in revs:
            if rev.get("version") in seen:
                continue
            seen.add(rev.get("version"))
            print(f"v{rev.get('version'):<6} draft={rev.get('draft')}  id={rev.get('id')}  "
                  f"parent={rev.get('parent_revision_version')}  {rev.get('created_at', '')}")
        nxt = None
        if isinstance(body, dict):
            nxt = (body.get("next_cursor") or body.get("next") or
                   (body.get("page_info") or {}).get("next_cursor") or
                   (body.get("revisions") or {}).get("next_cursor"))
            edges = body.get("revisions", {}).get("data") if isinstance(body.get("revisions"), dict) else None
            if edges:
                nxt = nxt or (edges[-1] or {}).get("cursor")
        if not nxt or nxt == args.after or not args.all:
            break
        args.after = nxt
        path = f"projects/{args.project_id}/revisions"
    print("tip: pass --all to page through every revision")

def list_relay_assets(r, pid, version):
    _, hdrs, body = r.get(f"projects/{pid}/revisions/{version}/assets")
    assets = body.get("assets", []) if isinstance(body, dict) else []
    relay_meta = body.get("relay", {}) if isinstance(body, dict) else {}
    return assets, relay_meta, hdrs

def cmd_assets(args):
    r = require_relay(args.token_file)
    assets, meta, hdrs = list_relay_assets(r, args.project_id, args.version)
    by_path = {}
    for a in assets:
        by_path.setdefault(a.get("path"), []).append(a)
    dups = [p for p, v in by_path.items() if len(v) > 1]
    uploading = meta.get("uploading_paths") or [a["path"] for a in assets if a.get("state") == "uploading"]
    print(f"{len(assets)} assets @ v{args.version}  (listing: {hdrs.get('X-Relay-Listing', '?')})")
    if meta.get("duplicate_paths") or dups:
        print(f"  duplicate paths: {meta.get('duplicate_paths') or dups}")
    if uploading:
        print(f"  uploading (stuck?) paths: {uploading}")
    for a in sorted(assets, key=lambda a: a.get("path") or ""):
        print(f"  {str(a.get('size')):>10}  {a.get('state', '?'):<9}  {a.get('path')}")

def cmd_create(args):
    r = require_relay(args.token_file)
    body = {"visibility": args.visibility}
    if args.title:
        body["title"] = args.title   # harmless if upstream ignores it; PATCH below sets it for sure
    _, _, resp = r.post("projects", json_body=body)
    p = unwrap_project(resp)
    pid = p.get("id")
    if not pid:
        print("create response (no project id found — inspect before retrying):")
        print(json.dumps(resp, indent=2)[:3000]); return
    rev = resp.get("project_revision") if isinstance(resp, dict) else None
    print(f"created project {pid}: https://websim.com/p/{pid}")
    if rev and rev.get("version") is not None:
        print(f"  draft v{rev['version']} (id={rev.get('id')}) — preview: "
              f"https://websim.com/p/{pid}/{rev['version']}")
    else:
        print("  no draft returned; run `revisions` then `draft` to create one.")

def cmd_draft(args):
    r = require_relay(args.token_file)
    if args.parent is None:
        _, _, body = r.get(f"projects/{args.project_id}")
        args.parent = unwrap_project(body).get("current_version")
        if args.parent is None:
            raise SystemExit("no current_version on project and no --parent given")
    _, _, resp = r.post(f"projects/{args.project_id}/revisions",
                        json_body={"parent_version": args.parent})
    rev = (resp.get("project_revision") or resp) if isinstance(resp, dict) else {}
    ver = rev.get("version"); rid = rev.get("id")
    print(f"draft created: project {args.project_id} v{ver} (id={rid}, parent v{args.parent})")
    if ver is not None:
        print(f"preview: https://websim.com/p/{args.project_id}/{ver}")
        # remember it so watch/push/upload can omit pid/version
        save_binding(args.project_id, ver, args.dir)

def cmd_finalize(args):
    r = require_relay(args.token_file)
    _, _, resp = r.patch(f"projects/{args.project_id}/revisions/{args.version}",
                         json_body={"draft": False})
    rev = (resp.get("project_revision") or resp) if isinstance(resp, dict) else {}
    print(f"finalize response draft={rev.get('draft')} — verify with `revisions`")

def cmd_publish(args):
    r = require_relay(args.token_file)
    _, _, resp = r.patch(f"projects/{args.project_id}", json_body={"current_version": args.version})
    p = unwrap_project(resp)
    print(f"project now points at v{p.get('current_version')} (asked for {args.version}) — verify with `info`")

def cmd_experiment(args):
    r = require_relay(args.token_file)
    base = f"projects/{args.project_id}/experiment"
    if args.action == "stats":
        _, _, body = r.get(base + "/stats")
    elif args.action == "stop":
        _, _, body = r.delete(base)
    else:
        _, _, body = r.get(base) if args.action == "show" else r.post(base, json_body={})
    print(json.dumps(body, indent=2)[:3000])

# ---------------------------------------------------------------- upload sync

def guess_ctype(path):
    return mimetypes.guess_type(path)[0] or "application/octet-stream"

def scan_local(root, include=None, exclude=None):
    """{relpath: (bytes, sha256)} for every uploadable file under root."""
    out = {}
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in SKIP_NAMES]
        for fn in filenames:
            if fn in SKIP_NAMES or fn.endswith(".part"):
                continue
            full = os.path.join(dirpath, fn)
            rel = os.path.relpath(full, root).replace(os.sep, "/")
            if include and not any(fnmatch.fnmatch(rel, p) for p in include):
                continue
            if exclude and any(fnmatch.fnmatch(rel, p) for p in exclude):
                continue
            data = open(full, "rb").read()
            out[rel] = (data, hashlib.sha256(data).hexdigest())
    return out

def load_local_state(d):
    p = os.path.join(d, STATE_FILE)
    if os.path.isfile(p):
        try:
            return json.load(open(p))
        except Exception:
            return {}
    return {}

def save_local_state(d, assets):
    """Record {path: {size, bucket_key, updated_at, md5}} for downloaded assets.

    md5 is taken from the local copy when it is present and size-matches the
    listing (download just wrote it); otherwise it is left None. The extra
    fields let `compare --fast` verify same-size files with zero requests.
    """
    paths = {}
    for a in assets:
        entry = {"size": a.get("size"), "bucket_key": a.get("bucket_key"),
                 "updated_at": a.get("updated_at"), "md5": None}
        local = os.path.join(d, *a["path"].split("/")) if d else None
        if local and entry["size"] is not None and os.path.isfile(local) \
                and os.path.getsize(local) == entry["size"]:
            try:
                entry["md5"] = file_md5(local)
            except OSError:
                pass
        paths[a["path"]] = entry
    try:
        json.dump({"paths": paths}, open(os.path.join(d, STATE_FILE), "w"), indent=1)
    except Exception:
        pass

def merge_local_state(d, paths):
    """Merge {path: entry} into the dir's state file, preserving other keys
    (e.g. a saved binding). Entries merge field-wise; None never clobbers."""
    st = load_local_state(d) if d else {}
    cur = st.get("paths") if isinstance(st.get("paths"), dict) else {}
    for p, entry in (paths or {}).items():
        merged = dict(cur.get(p) or {})
        for k, v in entry.items():
            if v is not None:
                merged[k] = v
        cur[p] = merged
    st["paths"] = cur
    try:
        with open(os.path.join(d, STATE_FILE), "w") as f:
            json.dump(st, f, indent=1)
    except Exception:
        pass

def save_binding(pid, version, d):
    """Remember project+draft for a directory (in its state file)."""
    st = load_local_state(d) if d else {}
    st["binding"] = {"project_id": pid, "version": version}
    if d:
        try:
            json.dump(st, open(os.path.join(d, STATE_FILE), "w"), indent=1)
        except Exception:
            pass

def load_binding(d):
    st = load_local_state(d)
    return (st.get("binding") or {})

def plan_uploads(r, pid, version, local, if_absent=False):
    """Diff local files against the remote listing. Returns (to_upload, skipped_existing)."""
    assets, meta, _ = list_relay_assets(r, pid, version)
    remote = {}
    for a in assets:
        if a.get("path") not in remote:      # first record wins; dups flagged in `assets` cmd
            remote[a["path"]] = a
    to_up, skipped = [], []
    for path, (data, sha) in sorted(local.items()):
        cur = remote.get(path)
        if cur and cur.get("size") == len(data):
            continue                          # same size: assume unchanged (no hash upstream)
        if cur and if_absent:
            skipped.append(path); continue
        to_up.append((path, data, (cur or {}).get("id")))
    return to_up, skipped, remote

def upload_batch(r, pid, version, batch, if_absent=False, max_retries=2):
    """batch: [(path, bytes, existingAssetId|None)] -> uploaded paths.
    Handles 409 WRITE_UNCERTAIN by resending only `missing` with a NEW key."""
    paths = [b[0] for b in batch]
    attempts = 0
    while True:
        attempts += 1
        contents = []
        files = []
        for i, (path, data, existing_id) in enumerate(batch):
            entry = {"size": len(data)}          # exact byte count of the file part
            if existing_id:
                entry["existingAssetId"] = existing_id
            contents.append(entry)
            files.append((str(i), path, data, guess_ctype(path)))
        headers = {"Idempotency-Key": idem_key()}
        if if_absent:
            headers["X-Relay-If-Absent"] = "1"
        try:
            status, hdrs, body = r.post(
                f"projects/{pid}/revisions/{version}/assets",
                form=([("contents", json.dumps(contents))],
                      [(str(i), fn, data, ct) for i, (_, fn, data, ct) in enumerate(files)]),
                extra_headers=headers, timeout=120)
            if hdrs.get("X-Relay-Write") == "committed" or status in (200, 201, 204):
                done = [p for p in paths]
                skipped = int(hdrs.get("X-Relay-Skipped-Count") or 0)
                if skipped:
                    print(f"  relay skipped {skipped} already-existing path(s)")
                return done, []
            # unexpected status without WRITE_UNCERTAIN: treat as uncertain, read back
            landed, missing = read_back(r, pid, version, batch)
            return landed, missing
        except HttpError as e:
            if e.status == 409 and isinstance(e.body, dict) and \
                    (e.body.get("error", {}).get("code") == "WRITE_UNCERTAIN" or
                     e.body.get("code") == "WRITE_UNCERTAIN" or "landed" in e.body or
                     "WRITE_UNCERTAIN" in str(e.body)):
                landed = e.body.get("landed") or []
                missing = e.body.get("missing") or []
                print(f"  WRITE_UNCERTAIN: landed={len(landed)} missing={len(missing)} "
                      f"(resending ONLY missing, new key)")
                if not missing or attempts > max_retries:
                    return landed, missing
                # rebuild from CURRENT listing: fresh existingAssetId, never resend landed
                _, meta, _ = list_relay_assets(r, pid, version)
                cur = {}
                assets_now, _, _ = list_relay_assets(r, pid, version)
                for a in assets_now:
                    cur.setdefault(a.get("path"), a)
                by_path = {b[0]: b for b in batch}
                batch = [(p, by_path[p][1], (cur.get(p) or {}).get("id")) for p in missing if p in by_path]
                paths = [b[0] for b in batch]
                if not batch:
                    return landed, []
                continue
            raise

def read_back(r, pid, version, batch):
    assets, _, _ = list_relay_assets(r, pid, version)
    present = {a.get("path") for a in assets}
    landed = [p for p, _, _ in batch if p in present]
    missing = [p for p, _, _ in batch if p not in present]
    return landed, missing

def chunk_batches(items, limit=BATCH_LIMIT):
    batch, size = [], 0
    for it in items:
        n = len(it[1])
        if batch and size + n > limit:
            yield batch; batch, size = [], 0
        batch.append(it); size += n + 512        # multipart overhead slack
    if batch:
        yield batch

def target_from_args(args):
    """(pid, version, dir) with state-file binding as fallback."""
    d = getattr(args, "dir", None)
    pid = getattr(args, "project_id", None)
    ver = getattr(args, "version", None)
    # `watch ./localdir` / `push ./localdir`: a path in the project_id slot is a dir
    if pid and ver is None and d in (None, ".") and (os.path.isdir(pid) or "/" in pid or pid.startswith(".")):
        d, pid = pid, None
    if d and (not pid or ver is None):
        b = load_binding(d)
        pid = pid or b.get("project_id")
        ver = ver if ver is not None else b.get("version")
    return pid, ver, d

def do_push(args, local_override=None, quiet_nochange=True):
    r = require_relay(args.token_file)
    pid, ver, d = target_from_args(args)
    if not pid or ver is None:
        raise SystemExit("need project id + draft version (args, or a binding saved by `draft`/`watch`)")
    # preflight: confirm the revision is still a draft (not a lock)
    _, _, revs_body = r.get(f"projects/{pid}/revisions")
    mine = [x for x in revisions_of(revs_body) if x.get("version") == ver]
    if mine and mine[0].get("draft") is False:
        raise SystemExit(f"v{ver} is FINALIZED (draft=false) — refusing to upload. Create a new draft.")
    local = local_override if local_override is not None else scan_local(d, args.include, args.exclude)
    to_up, skipped_exist, _ = plan_uploads(r, pid, ver, local, if_absent=args.if_absent)
    if skipped_exist:
        print(f"  --if-absent: skipping {len(skipped_exist)} existing")
    if not to_up:
        if quiet_nochange:
            print(f"[{now_str()}] no changes (v{ver}: {len(local)} local files match)")
        return []
    uploaded = []
    for batch in chunk_batches(to_up):
        done, missing = upload_batch(r, pid, ver, batch, if_absent=args.if_absent)
        uploaded += done
        for p in done:
            print(f"[{now_str()}] ↑ {p} ({fmt_bytes(len(local[p][0]))})")
        for p in missing:
            print(f"[{now_str()}] ! still missing after retry: {p}")
    # verify by re-listing
    assets, meta, _ = list_relay_assets(r, pid, ver)
    present = {a.get("path"): a for a in assets}
    bad = [p for p, _, _ in to_up if p not in present or present[p].get("size") != len(local[p][0])]
    up = meta.get("uploading_paths") or []
    if bad:
        print(f"  verify: {len(bad)} path(s) not confirmed: {bad[:10]}")
    if up:
        print(f"  verify: {len(up)} path(s) stuck 'uploading': {up[:10]} "
              f"(delete-file then re-push)")
    print(f"[{now_str()}] pushed {len(uploaded)} file(s) to v{ver} — "
          f"preview: https://websim.com/p/{pid}/{ver}")
    return uploaded

def cmd_upload(args):
    do_push(args, quiet_nochange=False)

def cmd_watch(args):
    r = require_relay(args.token_file)
    pid, ver, d = target_from_args(args)
    if args.draft:
        if not pid:
            raise SystemExit("watch --draft needs a --project-id (or a downloaded dir binding)")
        if args.parent is None:
            _, _, body = r.get(f"projects/{pid}")
            args.parent = unwrap_project(body).get("current_version")
        _, _, resp = r.post(f"projects/{pid}/revisions", json_body={"parent_version": args.parent})
        rev = (resp.get("project_revision") or resp) if isinstance(resp, dict) else {}
        ver = rev.get("version")
        if ver is None:
            raise SystemExit(f"draft create returned no version: {str(resp)[:300]}")
        args.project_id, args.version = pid, ver
        save_binding(pid, ver, d)
        print(f"draft v{ver} created from v{args.parent} — preview: https://websim.com/p/{pid}/{ver}")
    if not pid or ver is None:
        raise SystemExit("need --project-id + version, or --draft (with --parent/--project-id), "
                         "or a binding in the dir (run `draft`/`download` there first)")
    args.project_id, args.version, args.dir = pid, ver, d
    print(f"watching {d} -> project {pid} v{ver} (Ctrl-C to stop). First pass uploads everything new/changed.")
    print(f"preview: https://websim.com/p/{pid}/{ver}")
    # initial sync
    do_push(args)
    last = {p: sha for p, (_, sha) in scan_local(d, args.include, args.exclude).items()}
    try:
        while True:
            time.sleep(args.interval)
            cur = {p: sha for p, (_, sha) in scan_local(d, args.include, args.exclude).items()}
            changed = {p for p in set(cur) | set(last) if cur.get(p) != last.get(p)}
            deleted = [p for p in changed if p not in cur]
            if deleted and args.delete:
                for p in sorted(deleted):
                    try:
                        r.delete(f"projects/{pid}/revisions/{ver}/assets/{urllib.parse.quote(p, safe='/')}",
                                 extra_headers={"Idempotency-Key": idem_key()})
                        print(f"[{now_str()}] ↓ deleted {p}")
                    except HttpError as e:
                        print(f"[{now_str()}] ! delete {p}: HTTP {e.status}")
            if changed - set(deleted):
                do_push(args, local_override=scan_local(d, args.include, args.exclude))
            last = cur
    except KeyboardInterrupt:
        print("\nwatch stopped")

def cmd_delete_file(args):
    r = require_relay(args.token_file)
    enc = urllib.parse.quote(args.path, safe="/")
    _, _, _ = r.delete(f"projects/{args.project_id}/revisions/{args.version}/assets/{enc}",
                       extra_headers={"Idempotency-Key": idem_key()})
    print(f"deleted {args.path} @ v{args.version}")

def cmd_db(args):
    r = require_relay(args.token_file)
    params = []
    for raw in args.param or []:
        try:
            params.append(json.loads(raw))
        except Exception:
            params.append(raw)
    body = {"sql": args.sql, "params": params, "mode": "query"}
    try:
        _, _, resp = r.post(f"projects/{args.project_id}/backend/query", json_body=body, timeout=60)
    except HttpError as e:
        if e.status in (408, 504, 0) or "timed out" in str(e.body).lower():
            print("write may have committed despite the timeout — verify with a SELECT "
                  "before retrying (see docs 09/12).")
        raise
    print(json.dumps(resp, indent=2)[:6000])

# ---------------------------------------------------------------- init scaffold

INIT_FILES = {
    "index.html": """<!doctype html>
<html lang="en"><head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>my app</title>
<link rel="stylesheet" href="style.css">
</head><body>
<canvas id="view"></canvas>
<script type="module" src="app.js"></script>
</body></html>
""",
    "app.js": """// Browser entry. The Websim runtime (window.websim, WebsimSocket) is injected
// on websim.com / builder preview — it does not exist on a bare local server.
// Read relay-notes.md / docs 10-12 before using AI, uploads or multiplayer.
const room = await WebsimSocket.joinRoom().catch(e => {
  console.warn("no room (local/dev or signed-out):", e?.reason || e);
  return null;
});
if (room) room.onmessage = (ev) => { try { console.log(JSON.parse(ev.data)); } catch {} };
console.log("app booted", new URL(location.href).search);
""",
    "style.css": "html,body{margin:0;height:100%;background:#161b22;color:#e6edf3;font-family:system-ui,sans-serif}\n#view{display:block;width:100%;height:100%}\n",
    "server.js": """// Root server.js — Cloudflare Workers module (self-contained, no imports).
// Export default fetch for /api/* routes and `room` for realtime multiplayer.
// Identity: trust x-websim-user-id headers, never client-supplied ids.
// See docs 12 + reference/backend.md before adding handlers.
export const room = {
  onConnect(conn, room, env) { conn.send(JSON.stringify({ type: "welcome" })); },
  onMessage(conn, message, room, env) { /* parse + validate; message is a JSON string */ },
  onClose(conn, room, env) {},
};
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/api/health") return Response.json({ ok: true });
    return new Response("not found", { status: 404 });
  },
};
""",
    "README.local.md": """# Local notes
- Live loop: `python3 websim_tools.py watch <project_id> <draft_version> .`
- Preview the draft at https://websim.com/p/<project_id>/<draft_version>
- This folder's .env / state files are never uploaded (see SKIP list).
""",
}

def cmd_init(args):
    os.makedirs(args.dir, exist_ok=True)
    for name, content in INIT_FILES.items():
        dest = os.path.join(args.dir, name)
        if os.path.exists(dest):
            print(f"  skip (exists): {name}"); continue
        os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
        open(dest, "w", encoding="utf-8").write(content)
        print(f"  wrote {name}")
    print(f"scaffolded {args.dir}/ — next: create a project, make a draft, then `watch`.")

# ---------------------------------------------------------------- cli

def main():
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--token-file", default=None,
                    help="file containing the Relay key (default: RELAY_TOKEN env / .env)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    d = sub.add_parser("download", help="download a public project via the bucket method (no Relay key)")
    d.add_argument("target", help="slug URL, .on.websim.com URL, or project id[:version]")
    d.add_argument("--out"); d.add_argument("--workers", type=int, default=16)
    d.add_argument("--include", action="append", default=[])
    d.add_argument("--exclude", action="append", default=[])
    d.add_argument("--dry-run", action="store_true"); d.add_argument("--timing", action="store_true")
    d.set_defaults(fn=cmd_download)

    s = sub.add_parser("status", help="Relay connection status"); s.add_argument("--verify", action="store_true"); s.set_defaults(fn=cmd_status)
    s = sub.add_parser("me", help="who am I (Relay user)"); s.set_defaults(fn=cmd_me)
    s = sub.add_parser("projects", help="list projects"); s.add_argument("--user"); s.set_defaults(fn=cmd_projects)
    s = sub.add_parser("info", help="project metadata"); s.add_argument("project_id"); s.set_defaults(fn=cmd_info)
    s = sub.add_parser("revisions", help="list revisions"); s.add_argument("project_id")
    s.add_argument("--all", action="store_true"); s.add_argument("--after"); s.set_defaults(fn=cmd_revisions)

    c = sub.add_parser("create", help="create a project (default public)")
    c.add_argument("--visibility", default="public", choices=["public", "unlisted"])
    c.add_argument("--title"); c.set_defaults(fn=cmd_create)

    dr = sub.add_parser("draft", help="create a draft revision")
    dr.add_argument("project_id"); dr.add_argument("--parent", type=int)
    dr.add_argument("--dir", help="remember this draft for the dir (state file)"); dr.set_defaults(fn=cmd_draft)

    a = sub.add_parser("assets", help="list assets of a revision (via Relay)")
    a.add_argument("project_id"); a.add_argument("version", type=int); a.set_defaults(fn=cmd_assets)

    for name, helptext, fn in [("upload", "upload every changed/new local file to a draft", cmd_upload),
                               ("push", "alias of upload (changed files only)", cmd_upload)]:
        u = sub.add_parser(name, help=helptext)
        u.add_argument("project_id", nargs="?"); u.add_argument("version", type=int, nargs="?")
        u.add_argument("dir", nargs="?", default=".")
        u.add_argument("--include", action="append", default=[])
        u.add_argument("--exclude", action="append", default=[])
        u.add_argument("--if-absent", action="store_true", help="skip paths that already exist upstream")
        u.set_defaults(fn=fn)

    w = sub.add_parser("watch", help="live-sync: push local changes to a draft as you save")
    w.add_argument("project_id", nargs="?"); w.add_argument("version", type=int, nargs="?")
    w.add_argument("dir", nargs="?", default=".")
    w.add_argument("--draft", action="store_true", help="create a fresh draft first")
    w.add_argument("--parent", type=int, help="parent version for --draft (default: current_version)")
    w.add_argument("--interval", type=float, default=1.0, help="poll seconds (default 1)")
    w.add_argument("--delete", action="store_true", help="also delete upstream files removed locally")
    w.add_argument("--include", action="append", default=[]); w.add_argument("--exclude", action="append", default=[])
    w.add_argument("--if-absent", action="store_true")
    w.set_defaults(fn=cmd_watch, if_absent=False)

    for name, helptext, fn in [("delete-file", "delete one asset from a revision", cmd_delete_file)]:
        x = sub.add_parser(name, help=helptext)
        x.add_argument("project_id"); x.add_argument("version", type=int); x.add_argument("path")
        x.set_defaults(fn=fn)

    f = sub.add_parser("finalize", help="finalize a draft (draft=false) — only when asked")
    f.add_argument("project_id"); f.add_argument("version", type=int); f.set_defaults(fn=cmd_finalize)
    p = sub.add_parser("publish", help="point project at a version (current_version) — only when asked")
    p.add_argument("project_id"); p.add_argument("version", type=int); p.set_defaults(fn=cmd_publish)

    e = sub.add_parser("experiment", help="A/B experiment: show|start|stop|stats")
    e.add_argument("project_id"); e.add_argument("action", nargs="?", default="stats",
                                                 choices=["show", "start", "stop", "stats"]); e.set_defaults(fn=cmd_experiment)

    db = sub.add_parser("db", help="direct SQLite via Relay backend/query")
    db.add_argument("project_id"); db.add_argument("sql")
    db.add_argument("--param", action="append", default=[], help="JSON value (or raw string), repeatable")
    db.set_defaults(fn=cmd_db)

    init = sub.add_parser("init", help="scaffold a local project folder")
    init.add_argument("dir"); init.set_defaults(fn=cmd_init)

    # compare parses its positionals by hand: a plain optional `version`
    # positional would greedily claim a following file name (or error on it),
    # so `version` + `files...` arrive as one list and cmd_compare splits a
    # leading all-digits token off as the version.
    cp = sub.add_parser("compare", help="read-only: compare local files to a published version (no Relay key, no download)")
    cp.add_argument("project_id", help="project id (or slug URL / id:version)")
    cp.add_argument("rest", nargs="*", metavar="[version] [file...]",
                    help="optional version, then files/dirs to compare (default: whole --dir)")
    cp.add_argument("--dir", default=".", help="local folder to compare (default .)")
    grp = cp.add_mutually_exclusive_group()
    grp.add_argument("--exact", action="store_true",
                     help="HEAD the CDN per same-size file, compare ETag MD5s (default)")
    grp.add_argument("--fast", action="store_true",
                     help="no HEADs: size + recorded manifest; same-size without md5 -> unknown")
    cp.add_argument("--json", action="store_true", help="print the full result dict as JSON")
    cp.add_argument("--write-manifest", action="store_true",
                    help="update .websim-tools-state.json with bucket_key/updated_at/md5")
    cp.add_argument("--workers", type=int, default=16, help="HEAD concurrency (default 16)")
    cp.set_defaults(fn=cmd_compare)

    # `compare` needs its free-form [version] [file...] tail to survive options
    # in ANY position (`compare <id> 70 --dir D a.js`, `compare <id> a.js
    # --fast`, ...). Argparse cannot resume a `*` positional after an option,
    # so pull compare's own flags out of argv by hand first, then let
    # parse_known_args handle the rest of the CLI normally.
    if len(sys.argv) > 1 and sys.argv[1] == "compare":
        # --help anywhere before `--`: let argparse print compare help + exit 0
        _head = sys.argv[2:]
        if "--" in _head:
            _head = _head[:_head.index("--")]
        if "-h" in _head or "--help" in _head:
            ap.parse_args()          # exits via the help action
        rest_argv, positionals = [], []
        it = iter(sys.argv[2:])
        flags_with_value = {"--dir", "--workers", "--token-file"}
        flags_bool = {"--exact", "--fast", "--json", "--write-manifest", "-h", "--help"}
        seen_dd = False
        for tok in it:
            if seen_dd:
                positionals.append(tok)
            elif tok == "--":
                seen_dd = True
            elif tok in flags_bool or (tok.startswith("--") and tok[2:].split("=", 1)[0]
                                       and "--" + tok[2:].split("=", 1)[0] in flags_bool):
                rest_argv.append(tok)
            elif tok in flags_with_value:
                rest_argv.append(tok)
                try:
                    rest_argv.append(next(it))
                except StopIteration:
                    ap.error(f"compare: {tok} needs a value")
            elif tok.startswith("--") and tok[2:].split("=", 1)[0] in flags_with_value:
                rest_argv.append(tok)
            elif tok.startswith("-") and tok != "-":
                ap.error(f"compare: unrecognized option {tok!r} (see `compare --help`)")
            else:
                positionals.append(tok)
        if not positionals:
            ap.error("compare: project_id is required")
        sys.argv = [sys.argv[0], "compare"] + rest_argv + [positionals[0], "--"] + positionals[1:]
        args, _unknown = ap.parse_known_args()
        if _unknown:
            ap.error(f"compare: unrecognized arguments: {' '.join(_unknown)}")
        rest = list(getattr(args, "rest", []) or [])
        if rest and rest[0].isdigit():
            args.version = int(rest.pop(0))
        else:
            args.version = None
        args.files = rest
    else:
        args = ap.parse_args()
    try:
        sys.stdout.reconfigure(line_buffering=True)   # watch/push logs stream live
    except Exception:
        pass
    try:
        args.fn(args)
    except BrokenPipeError:
        try:
            sys.stdout.close()
        except Exception:
            pass
        sys.exit(2)

if __name__ == "__main__":
    main()
