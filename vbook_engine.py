#!/usr/bin/env python3
"""vBook extension engine for Linux (Python + QuickJS + BeautifulSoup).

Replicates the architecture of the vBook 1.3.1 Core Kit (Android/Kotlin):
  bootstrap.js (from VBookJsEngine) -> core.js -> crypto.js (when needed)
  -> addendum.js -> config globals -> extension script -> execute(...)

Host ops (`__([...])` in core.js) are implemented in Python:
  HTTP via requests, HTML via BeautifulSoup (Jsoup-like semantics),
  storage/config/cookies in memory (+ optional JSON persistence).
Browser/WebView, Graphics, AI and LocalBook ops are not available on
Linux Spaces and raise a clear error if an extension tries to use them.

Encrypted extension scripts (markers x0P1Xx / x0P2Xx / x0P3Xx) are
decrypted with the same libvbcrypto.so the official vBook desktop build
uses on Linux, driven through a tiny JNI host shim (assets/vbcrypto_host)
since there is no JVM on the Space. Format and call convention follow
VBookSourceCrypto.kt from the Core Kit: restore Base64 markers, then
v2Decrypt(source, author, payload), falling back to v1Decrypt.
"""
import base64
import json
import os
import re
import time
from pathlib import Path
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup, NavigableString, Tag

ASSETS = Path(__file__).with_name("assets")
ENCRYPTED_MARKERS = ("x0P1Xx", "x0P2Xx", "x0P3Xx")
UA_CHROME = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
             "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")


class ExtensionError(RuntimeError):
    pass


class EncryptedExtensionError(ExtensionError):
    pass


# ---------------------------------------------------------------------------
# Encrypted script support (port of VBookSourceCrypto.kt from the Core Kit,
# crypto itself by the bundled libvbcrypto.so via the JNI shim).
# ---------------------------------------------------------------------------
_SHIM_DIR = None


def _shim_dir():
    """Copy the shim binary + library to a temp dir with exec permission
    (file modes are not guaranteed after a Space commit)."""
    global _SHIM_DIR
    if _SHIM_DIR is not None:
        return _SHIM_DIR
    import shutil
    import tempfile
    dest = Path(tempfile.mkdtemp(prefix="vbcrypto-"))
    for name in ("vbcrypto_host", "libvbcrypto.so"):
        src = ASSETS / name
        if not src.exists():
            raise EncryptedExtensionError(
                "Thiếu libvbcrypto.so/vbcrypto_host trong assets nên chưa giải mã được extension.")
        shutil.copyfile(src, dest / name)
    (dest / "vbcrypto_host").chmod(0o755)
    _SHIM_DIR = dest
    return dest


def _looks_like_js(text: str) -> bool:
    if not text.strip():
        return False
    if any(ord(c) < 32 and c not in "\n\r\t" for c in text):
        return False
    sample = text[:4096]
    return any(tok in sample for tok in (
        "function", "=>", "return", "var ", "let ", "const ",
        "module.exports", "load(", "class ", "Response.", ";", "{"))


def decrypt_script(text: str, source: str, author: str):
    """Decrypt one encrypted script; return plaintext JS or None."""
    restored = (text.replace("x0P1Xx", "+").replace("x0P2Xx", "/")
                .replace("x0P3Xx", "="))
    restored = "".join(restored.split())
    try:
        payload = base64.b64decode(restored, validate=True)
    except Exception:
        return None
    if len(payload) < 16 or len(payload) > 32 * 1024 * 1024:
        return None
    import subprocess
    import tempfile
    shim = _shim_dir()
    with tempfile.TemporaryDirectory(prefix="vbc-") as tmp:
        bin_path = Path(tmp) / "payload.bin"
        bin_path.write_bytes(payload)
        for version in ("v2", "v1"):
            out_path = Path(tmp) / f"out-{version}.js"
            try:
                proc = subprocess.run(
                    [str(shim / "vbcrypto_host"), str(shim / "libvbcrypto.so"),
                     version, source or "", author or "",
                     str(bin_path), str(out_path)],
                    capture_output=True, timeout=30)
            except Exception:
                return None
            if proc.returncode != 0 or not out_path.exists():
                continue
            try:
                plain = out_path.read_bytes().decode("utf-8")
            except UnicodeDecodeError:
                continue
            if not any(m in plain for m in ENCRYPTED_MARKERS) and _looks_like_js(plain):
                return plain
    return None


def _norm_text(el) -> str:
    text = el.get_text(" ") if hasattr(el, "get_text") else str(el)
    return re.sub(r"\s+", " ", text).strip()


VOID_TAGS = {"area", "base", "br", "col", "embed", "hr", "img", "input",
             "link", "meta", "param", "source", "track", "wbr"}


def _escape_text(s: str) -> str:
    return (s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
             .replace("\xa0", "&nbsp;"))


def _escape_attr(s: str) -> str:
    return (s.replace("&", "&amp;").replace('"', "&quot;")
             .replace("\xa0", "&nbsp;"))


def serialize(node) -> str:
    """Jsoup-style HTML serialization: attributes keep source order
    (BeautifulSoup's str() sorts them alphabetically, which breaks
    extensions that string-search the serialized HTML)."""
    from bs4 import Comment, Doctype, CData
    if isinstance(node, BeautifulSoup):
        return "".join(serialize(c) for c in node.contents)
    if isinstance(node, Tag):
        parts = ["<", node.name]
        for key, val in node.attrs.items():
            if val is None:
                parts.append(f" {key}")
            elif isinstance(val, list):
                parts.append(f' {key}="{_escape_attr(" ".join(str(v) for v in val))}"')
            else:
                parts.append(f' {key}="{_escape_attr(str(val))}"')
        parts.append(">")
        if node.name in VOID_TAGS:
            return "".join(parts)
        parts.append("".join(serialize(c) for c in node.contents))
        parts.append(f"</{node.name}>")
        return "".join(parts)
    if isinstance(node, Comment):
        return f"<!--{node}-->"
    if isinstance(node, Doctype):
        return f"<!doctype {node}>"
    if isinstance(node, CData):
        return str(node)
    if isinstance(node, NavigableString):
        return _escape_text(str(node))
    return _escape_text(str(node))


def _inner_html(el) -> str:
    if isinstance(el, BeautifulSoup):
        body = el.body
        if body is not None:
            return "".join(serialize(c) for c in body.contents)
        return serialize(el)
    return "".join(serialize(c) for c in el.contents)


def _outer_html(el) -> str:
    return serialize(el)


def _attr_value(el, name):
    if el is None or not isinstance(el, Tag):
        return ""
    val = el.get(name)
    if val is None:
        return ""
    if isinstance(val, list):
        return " ".join(str(v) for v in val)
    return str(val)


class Host:
    """State shared across script runs of one extension (like the app)."""

    def __init__(self, ext_dir: Path, source_url: str, storage_dir=None,
                 cookie: str = "", config_values=None):
        self.ext_dir = Path(ext_dir)
        self.source_url = source_url or ""
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": UA_CHROME})
        if cookie:
            self.session.headers["Cookie"] = cookie
        self.http_entries = {}
        self.elements = {}
        self.lists = {}
        self._next_id = 1
        self.storage_dir = Path(storage_dir) if storage_dir else None
        self.local_storage = self._load_store("localStorage")
        self.cache_storage = self._load_store("cacheStorage")
        self.config_values = dict(config_values or {})
        self.local_db = {}
        self.logs = []
        self._empty_soup = BeautifulSoup("<span></span>", "html.parser")
        self._empty_el = self._empty_soup.span

    # ---------- persistence ----------
    def _store_path(self, name):
        return self.storage_dir / f"{name}.json" if self.storage_dir else None

    def _load_store(self, name):
        path = self._store_path(name)
        if path and path.exists():
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except Exception:
                return {}
        return {}

    def _save_store(self, name, data):
        path = self._store_path(name)
        if path:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")

    # ---------- registries ----------
    def _new_id(self):
        self._next_id += 1
        return self._next_id

    def reg_el(self, el):
        if el is None:
            el = self._empty_el
        hid = self._new_id()
        self.elements[hid] = el
        return hid

    def reg_list(self, items):
        hid = self._new_id()
        self.lists[hid] = list(items or [])
        return hid

    def get_el(self, hid):
        return self.elements.get(int(hid)) if hid is not None else None

    def get_list(self, hid):
        return self.lists.get(int(hid)) if hid is not None else []

    # ---------- HTTP ----------
    def http_fetch(self, url, options_json):
        opts = {}
        if options_json and options_json not in ("undefined", "null"):
            try:
                opts = json.loads(options_json) or {}
            except Exception:
                opts = {}
        method = str(opts.get("method") or "GET").upper()

        def parse_map(value):
            if isinstance(value, str):
                try:
                    value = json.loads(value)
                except Exception:
                    return {}
            if isinstance(value, dict):
                return {str(k): str(v) for k, v in value.items()}
            return {}

        headers = parse_map(opts.get("headers"))
        queries = parse_map(opts.get("queries")) or parse_map(opts.get("params"))
        timeout = float(opts.get("timeout") or 0) / 1000.0 or 30.0
        body = opts.get("body")
        data = None
        content = None
        if isinstance(body, dict) and body.get("_isBlob"):
            content = base64.b64decode(body.get("_base64") or "")
            if body.get("type"):
                headers.setdefault("Content-Type", body["type"])
        elif isinstance(body, dict):
            data = {str(k): str(v) for k, v in body.items()}
        elif isinstance(body, str):
            content = body.encode("utf-8")
        resp = self.session.request(method, url, params=queries or None,
                                    headers=headers or None,
                                    data=content if content is not None else data,
                                    timeout=timeout)
        entry = {
            "status": resp.status_code,
            "statusText": resp.reason or "",
            "ok": 200 <= resp.status_code < 300,
            "url": resp.url,
            "headers": dict(resp.headers),
            "content": resp.content,
            "req_headers": dict(resp.request.headers) if resp.request else {},
            "req_url": resp.request.url if resp.request else url,
            "line_idx": 0,
        }
        hid = self._new_id()
        self.http_entries[hid] = entry
        return hid

    def http_entry(self, hid):
        entry = self.http_entries.get(int(hid))
        if entry is None:
            raise ExtensionError(f"Unknown HTTP response handle: {hid}")
        return entry

    def http_text(self, entry, charset=None):
        raw = entry["content"]
        candidates = []
        if charset:
            candidates.append(charset)
        ctype = entry["headers"].get("Content-Type", "")
        m = re.search(r"charset=([\w.-]+)", ctype, re.I)
        if m:
            candidates.append(m.group(1))
        candidates += ["utf-8", "windows-1258"]
        for enc in candidates:
            try:
                return raw.decode(enc)
            except Exception:
                continue
        return raw.decode("utf-8", errors="replace")

    # ---------- HTML ----------
    def parse_html(self, html_text):
        soup = BeautifulSoup(html_text or "", "html.parser")
        soup._vb_base = self.source_url
        return self.reg_el(soup)

    def select(self, el, css):
        if el is None or not isinstance(el, Tag):
            return []
        try:
            return list(el.select(css))
        except Exception:
            return []

    # ---------- main dispatch ----------
    def dispatch(self, op, args):
        a = list(args) + [None] * 6
        # ----- HTTP -----
        if op == "Http_fetch":
            return self.http_fetch(a[0], a[1])
        if op.startswith("HttpResponse_") or op.startswith("HttpRequest_"):
            entry = self.http_entry(a[0])
            kind = op.split("_", 1)[1]
            if kind == "headers" and op.startswith("HttpResponse_"):
                return json.dumps(entry["headers"])
            if kind == "headers":
                return json.dumps(entry["req_headers"])
            if kind == "header":
                key = str(a[1]).lower()
                for k, v in entry["headers"].items():
                    if k.lower() == key:
                        return v
                return None
            if op == "HttpRequest_header":
                key = str(a[1]).lower()
                for k, v in entry["req_headers"].items():
                    if k.lower() == key:
                        return v
                return None
            if kind == "status":
                return entry["status"]
            if kind == "statusText":
                return entry["statusText"]
            if kind == "ok":
                return entry["ok"]
            if kind == "url":
                return entry["url"] if op.startswith("HttpResponse_") else entry["req_url"]
            if kind == "text":
                return self.http_text(entry, a[1])
            if kind == "base64":
                return base64.b64encode(entry["content"]).decode()
            if kind == "raw":
                return entry["content"].decode("iso-8859-1")
            if kind == "readLine":
                lines = self.http_text(entry).splitlines()
                if entry["line_idx"] < len(lines):
                    line = lines[entry["line_idx"]]
                    entry["line_idx"] += 1
                    return line
                return None
        # ----- HTML -----
        if op == "HtmlDocument_parse":
            return self.parse_html(a[0])
        if op == "Html_clean":
            return self.html_clean(a[0], a[1])
        if op.startswith("HtmlElement_") or op.startswith("HtmlElements_"):
            return self.dispatch_html(op, a)
        # ----- storage / config / cookies -----
        if op.startswith("LocalStorage_") or op.startswith("CacheStorage_"):
            store = self.local_storage if op.startswith("LocalStorage_") else self.cache_storage
            name = "localStorage" if op.startswith("LocalStorage_") else "cacheStorage"
            kind = op.split("_", 1)[1]
            if kind == "setItem":
                store[str(a[0])] = str(a[1])
                self._save_store(name, store)
                return None
            if kind == "getItem":
                return store.get(str(a[0]))
            if kind == "removeItem":
                store.pop(str(a[0]), None)
                self._save_store(name, store)
                return None
            if kind == "clear":
                store.clear()
                self._save_store(name, store)
                return None
        if op == "LocalConfig_getItem":
            return self.config_values.get(str(a[0]))
        if op == "Cookie_get":
            return "; ".join(f"{c.name}={c.value}" for c in self.session.cookies)
        if op == "Cookie_set":
            pair = str(a[0]).split(";")[0]
            if "=" in pair:
                name, value = pair.split("=", 1)
                from urllib.parse import urlparse
                self.session.cookies.set(name.strip(), value.strip(),
                                         domain=urlparse(self.source_url).hostname or "")
            return None
        # ----- misc -----
        if op == "Log_log":
            self.logs.append(str(a[0]))
            return None
        if op == "Common_sleep":
            time.sleep(min(float(a[0] or 0), 10000) / 1000.0)
            return None
        if op.startswith("UserAgent_"):
            return UA_CHROME
        if op.startswith("LocalDatabase_"):
            return self.dispatch_db(op, a)
        if op.startswith("LocalBook_"):
            kind = op.split("_", 1)[1]
            if kind in ("getNames", "getQtNames", "getQtVietPhrases"):
                return "{}"
            if kind in ("getTableOfContent",):
                return "[]"
            return None
        if op == "Qt_translate":
            return None
        if op.startswith("Ai_"):
            return "[]" if a[0] is None and "getToolList" in op else None
        if op.startswith(("Browser_", "Engine_newBrowser", "Graphics2D_", "WebSocket_")):
            raise ExtensionError(
                f"Tính năng {op} cần trình duyệt/WebView của Android, không có trên Space Linux.")
        if op == "Script_execute":
            raise ExtensionError("Script_execute chưa được hỗ trợ trong bản bridge này.")
        raise ExtensionError(f"Host op chưa được hỗ trợ: {op}")

    def dispatch_db(self, op, a):
        book, table = str(a[0]), str(a[1])
        bucket = self.local_db.setdefault(book, {}).setdefault(table, {})
        kind = op.split("_", 1)[1]
        if kind == "upsert":
            bucket[str(a[2])] = str(a[3])
            return None
        if kind == "upsertAll":
            try:
                items = json.loads(a[2] or "{}")
                if isinstance(items, dict):
                    for k, v in items.items():
                        bucket[str(k)] = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)
            except Exception:
                pass
            return None
        if kind == "get":
            return bucket.get(str(a[2]))
        if kind == "delete":
            bucket.pop(str(a[2]), None)
            return None
        if kind == "clear":
            bucket.clear()
            return None
        if kind == "count":
            q = str(a[2] or "")
            return sum(1 for v in bucket.values() if q in str(v))
        if kind in ("list", "search"):
            q = str(a[2] or "") if kind == "search" else ""
            offset = int(a[3] or 0) if kind == "search" else int(a[2] or 0)
            limit = int(a[4] or -1) if kind == "search" else int(a[3] or -1)
            vals = [v for v in bucket.values() if not q or q in str(v)]
            vals = vals[offset:] if limit < 0 else vals[offset:offset + limit]
            return json.dumps(vals, ensure_ascii=False)
        return None

    def html_clean(self, html_text, tags_json):
        soup = BeautifulSoup(html_text or "", "html.parser")
        for tag in soup.select("script, style, iframe, noscript"):
            tag.decompose()
        try:
            allowed = json.loads(tags_json or "[]")
        except Exception:
            allowed = []
        if allowed:
            allowed = {str(t).lower() for t in allowed}
            for tag in soup.find_all(True):
                if tag.name not in allowed:
                    tag.unwrap()
        body = soup.body
        return "".join(str(c) for c in body.contents) if body else str(soup)

    def dispatch_html(self, op, a):
        is_list = op.startswith("HtmlElements_")
        kind = op.split("_", 1)[1]
        if is_list:
            items = self.get_list(a[0])
            if kind == "size":
                return len(items)
            if kind == "get":
                idx = int(a[1])
                return self.reg_el(items[idx] if 0 <= idx < len(items) else None)
            if kind == "first":
                return self.reg_el(items[0] if items else None)
            if kind == "last":
                return self.reg_el(items[-1] if items else None)
            if kind == "select":
                out = []
                for el in items:
                    out.extend(self.select(el, str(a[1])))
                return self.reg_list(out)
            if kind == "attr":
                return _attr_value(items[0], str(a[1])) if items else ""
            if kind == "setAttr":
                for el in items:
                    if isinstance(el, Tag):
                        el[str(a[1])] = str(a[2])
                return None
            if kind == "removeAttr":
                for el in items:
                    if isinstance(el, Tag):
                        el.attrs.pop(str(a[1]), None)
                return None
            if kind == "text":
                return " ".join(_norm_text(el) for el in items).strip()
            if kind == "html":
                return "".join(_inner_html(el) for el in items)
            if kind == "outerHtml":
                return "".join(_outer_html(el) for el in items)
            if kind == "remove":
                for el in items:
                    if isinstance(el, Tag):
                        el.decompose()
                return None
            if kind == "tagName":
                for el in items:
                    if isinstance(el, Tag):
                        el.name = str(a[1])
                return None
        else:
            el = self.get_el(a[0])
            if kind == "select":
                return self.reg_list(self.select(el, str(a[1])))
            if el is None or not isinstance(el, Tag):
                return "" if kind in ("attr", "text", "html", "outerHtml", "ownText", "tagName", "val") else None
            if kind == "attr":
                return _attr_value(el, str(a[1]))
            if kind == "setAttr":
                el[str(a[1])] = str(a[2])
                return None
            if kind == "removeAttr":
                el.attrs.pop(str(a[1]), None)
                return None
            if kind == "absUrl":
                val = _attr_value(el, str(a[1]))
                if not val:
                    return ""
                root = el
                while getattr(root, "parent", None) is not None:
                    root = root.parent
                base = getattr(root, "_vb_base", "") or self.source_url
                return urljoin(base, val)
            if kind == "text":
                return _norm_text(el)
            if kind == "ownText":
                raw = "".join(str(c) for c in el.contents if isinstance(c, NavigableString))
                return re.sub(r"\s+", " ", raw).strip()
            if kind == "html":
                return _inner_html(el)
            if kind == "outerHtml":
                return _outer_html(el)
            if kind == "remove":
                el.decompose()
                return None
            if kind == "attributes":
                attrs = {}
                for k, v in el.attrs.items():
                    attrs[k] = " ".join(str(x) for x in v) if isinstance(v, list) else str(v)
                return json.dumps(attrs)
            if kind == "parent":
                parent = el.parent
                return self.reg_el(parent if isinstance(parent, Tag) else None)
            if kind == "children":
                return self.reg_list([c for c in el.contents if isinstance(c, Tag)])
            if kind == "siblings":
                if el.parent is None:
                    return self.reg_list([])
                return self.reg_list([c for c in el.parent.contents
                                      if isinstance(c, Tag) and c is not el])
            if kind == "val":
                if el.name == "textarea":
                    return el.get_text()
                return _attr_value(el, "value")
            if kind == "hasClass":
                classes = el.get("class") or []
                return str(a[1]) in classes
            if kind == "tagName":
                if len([x for x in a if x is not None]) > 1 and a[1] is not None:
                    el.name = str(a[1])
                    return None
                return el.name or ""
        raise ExtensionError(f"Host op chưa được hỗ trợ: {op}")

    # DOM fast paths used by bootstrap.js
    def dom_int(self, op, hid, arg):
        if op == "HtmlElements_size":
            return len(self.get_list(hid))
        if op == "HtmlElements_get":
            items = self.get_list(hid)
            idx = int(arg) if str(arg).lstrip("-").isdigit() else -1
            return self.reg_el(items[idx] if 0 <= idx < len(items) else None)
        if op == "HtmlElements_first":
            items = self.get_list(hid)
            return self.reg_el(items[0] if items else None)
        if op == "HtmlElements_last":
            items = self.get_list(hid)
            return self.reg_el(items[-1] if items else None)
        if op == "HtmlElement_select":
            return self.reg_list(self.select(self.get_el(hid), arg))
        if op == "HtmlElements_select":
            out = []
            for el in self.get_list(hid):
                out.extend(self.select(el, arg))
            return self.reg_list(out)
        return -1

    def dom_str(self, op, hid, arg):
        if op == "HtmlElement_text":
            el = self.get_el(hid)
            return _norm_text(el) if isinstance(el, Tag) else ""
        if op == "HtmlElement_html":
            el = self.get_el(hid)
            return _inner_html(el) if isinstance(el, Tag) else ""
        if op == "HtmlElement_attr":
            return _attr_value(self.get_el(hid), arg)
        if op == "HtmlElements_text":
            return " ".join(_norm_text(el) for el in self.get_list(hid)).strip()
        if op == "HtmlElements_html":
            return "".join(_inner_html(el) for el in self.get_list(hid))
        if op == "HtmlElements_attr":
            items = self.get_list(hid)
            return _attr_value(items[0], arg) if items else ""
        return ""


class VBookExtension:
    def __init__(self, ext_dir, storage_dir=None, cookie="", config_overrides=None):
        self.ext_dir = Path(ext_dir)
        plugin_file = self.ext_dir / "plugin.json"
        if not plugin_file.exists():
            raise ExtensionError(f"Không thấy plugin.json trong {ext_dir}")
        self.plugin = json.loads(plugin_file.read_text(encoding="utf-8"))
        self.metadata = self.plugin.get("metadata", {})
        self.scripts = self.plugin.get("script", {})
        config_values = {}
        for field in self.plugin.get("config", []) or []:
            if isinstance(field, dict) and field.get("key"):
                config_values[str(field["key"])] = str(field.get("default") or "")
        if config_overrides:
            config_values.update({str(k): str(v) for k, v in config_overrides.items()})
        self.host = Host(self.ext_dir, self.metadata.get("source", ""),
                         storage_dir=storage_dir, cookie=cookie,
                         config_values=config_values)
        self._script_cache = {}

    def read_script(self, fname):
        if fname in self._script_cache:
            return self._script_cache[fname]
        text = ""
        for candidate in (self.ext_dir / "src" / fname, self.ext_dir / fname):
            if candidate.exists():
                text = candidate.read_text(encoding="utf-8", errors="replace")
                break
        if text and any(m in text for m in ENCRYPTED_MARKERS):
            plain = decrypt_script(text, self.metadata.get("source", ""),
                                   self.metadata.get("author", ""))
            if plain is None:
                raise EncryptedExtensionError(
                    f"Không giải mã được script {fname} của extension "
                    f"'{self.metadata.get('name')}'.")
            text = plain
        self._script_cache[fname] = text
        return text

    def run(self, role, *args, entry="execute"):
        """Run one script role (detail/toc/chap/...) and parse its Response."""
        fname = self.scripts.get(role)
        if not fname:
            raise ExtensionError(f"Extension không hỗ trợ script '{role}'.")
        import quickjs
        host = self.host
        ctx = quickjs.Context()
        ctx.set_memory_limit(64 * 1024 * 1024)
        ctx.set_max_stack_size(1024 * 1024)

        def core_exec(payload):
            try:
                arr = json.loads(payload or "[]")
                op = arr[0] if arr else ""
                result = host.dispatch(op, arr[1:])
                return json.dumps({"ok": True, "result": result})
            except Exception as exc:
                return json.dumps({"ok": False, "error": str(exc)})

        ctx.add_callable("__vbook_core_exec", core_exec)
        ctx.add_callable("__vbook_dom_int", lambda op, hid, arg: host.dom_int(op, hid, arg))
        ctx.add_callable("__vbook_dom_str", lambda op, hid, arg: host.dom_str(op, hid, arg))
        ctx.add_callable("__nb_load", lambda path: self.read_script(str(path)))
        ctx.add_callable("__nb_sleep", lambda ms: time.sleep(min(float(ms or 0), 10000) / 1000.0))
        ctx.add_callable("__nb_exec", lambda op, payload: "")

        ctx.eval((ASSETS / "bootstrap.js").read_text(encoding="utf-8"))
        ctx.eval((ASSETS / "core.js").read_text(encoding="utf-8"))
        script_text = self.read_script(fname)
        if "CryptoJS" in script_text:
            ctx.eval((ASSETS / "crypto.js").read_text(encoding="utf-8"))
        ctx.eval((ASSETS / "addendum.js").read_text(encoding="utf-8"))
        if host.config_values:
            cfg_js = "\n".join(
                f"globalThis[{json.dumps(k)}] = {json.dumps(v)};"
                for k, v in host.config_values.items())
            ctx.eval(cfg_js)
        # Pre-evaluate static load('...') at top level, like VBookJsEngine,
        # then strip those calls from the entry script.
        entry_text = script_text
        loaded = set()
        for _ in range(5):
            loads = re.findall(r"""^\s*load\(\s*['"]([^'"]+)['"]\s*\);?\s*$""",
                               entry_text, flags=re.M)
            fresh = [p for p in loads if p not in loaded and p.lower() != "core.js"]
            if not fresh:
                break
            for path in fresh:
                loaded.add(path)
                code = self.read_script(path)
                if code:
                    ctx.eval(code)
            entry_text = re.sub(r"""^\s*load\(\s*['"][^'"]+['"]\s*\);?\s*$""",
                                "", entry_text, flags=re.M)
        ctx.eval(entry_text)
        invoke = (
            "(function(){ const fn = (typeof execute === 'function') ? execute : null;"
            " if(!fn) throw new Error('Script thiếu hàm execute(...)');"
            f" const res = fn.apply(globalThis, {json.dumps(list(args))});"
            " return res == null ? null : (typeof res === 'string' ? res : JSON.stringify(res)); })();"
        )
        raw = ctx.eval(invoke)
        if raw is None:
            return None
        parsed = json.loads(raw)
        if isinstance(parsed, dict) and parsed.get("code") == 1:
            raise ExtensionError(f"Extension trả lỗi: {parsed.get('data')}")
        return parsed

    # Convenience wrappers returning Response.data
    def data(self, role, *args):
        out = self.run(role, *args)
        return out.get("data") if isinstance(out, dict) else out

    def detail(self, url):
        return self.data("detail", url)

    def toc(self, url):
        # Some extensions paginate the TOC through page.js first.
        if "page" in self.scripts:
            pages = self.data("page", url) or []
            chapters = []
            for page_url in pages:
                chapters.extend(self.data("toc", page_url) or [])
            return chapters
        return self.data("toc", url)

    def chap(self, url):
        return self.data("chap", url)
