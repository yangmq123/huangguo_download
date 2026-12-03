#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""hg_rip_async.py —— 作品 id + 集数 → 解密后的 .ts（asyncio 并发版）

相比同步版的三点改动：
  1. asyncio + httpx 并发拉流，分片级流水线（下载/解密/写盘重叠进行）
  2. AES 解密丢进线程池（cryptography 在 AES-NI 路径上会释放 GIL，多核真并行）
  3. 输出按作品名建目录、集数命名文件

输出布局：
    videos/<作品名>/001.ts
    videos/<作品名>/002.ts
    videos/<作品名>/_meta.json

用法：
    python hg_rip_async.py 16127 --list
    python hg_rip_async.py 16127                 # 默认集
    python hg_rip_async.py 16127 --ep 1-3
    python hg_rip_async.py 16127 --all --workers 12
    python hg_rip_async.py 16127 --ep 2 --limit 2 --out-dir _test

依赖：httpx、cryptography（--mp4 需要 ffmpeg）
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

# ─────────────────────────── 常量 ───────────────────────────
BASE = "https://huangguoai.com"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/141.0.0.0 Safari/537.36")
TS_PACKET = 188
SYNC = 0x47

INIT_JSON_RE = re.compile(
    r'<script id="videoInitialData" type="application/json">(.*?)</script>', re.S)
EPID_RE = re.compile(r'data-ep-id="(\d+)"')
ATTR_RE = re.compile(r'([A-Z0-9-]+)=("[^"]*"|[^,]*)')

RESERVED = {"CON", "PRN", "AUX", "NUL"} | {f"COM{i}" for i in range(1, 10)} \
    | {f"LPT{i}" for i in range(1, 10)}


def log(msg: str = "") -> None:
    print(msg, flush=True)


def human_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}GB"


def safe_name(name: str, fallback: str, limit: int = 80) -> str:
    """跨平台安全目录名：去非法字符/控制符、去尾部点与空格、避开 Windows 保留名。"""
    s = re.sub(r'[\\/:*?"<>|\x00-\x1f]', "_", name or "")
    s = re.sub(r"\s+", " ", s).strip().rstrip(". ")
    s = s[:limit].rstrip(". ")
    if not s:
        s = fallback
    if s.split(".")[0].upper() in RESERVED:
        s = "_" + s
    return s


# ─────────────────────────── HTTP ───────────────────────────
def make_session(vid: int, workers: int) -> httpx.AsyncClient:
    limits = httpx.Limits(max_connections=workers * 2, max_keepalive_connections=workers)
    return httpx.AsyncClient(
        headers={"User-Agent": UA, "Accept": "*/*",
                 "Accept-Language": "zh-CN,zh;q=0.9",
                 "Referer": f"{BASE}/video/{vid}/"},
        limits=limits, follow_redirects=True, timeout=30.0,
    )


async def fetch_bytes(sess: httpx.AsyncClient, url: str, timeout: float,
                      headers: dict | None = None, retries: int = 2) -> bytes:
    last: object = None
    for attempt in range(retries + 1):
        try:
            r = await sess.get(url, headers=headers or {}, timeout=timeout)
            if r.status_code == 200:
                return r.content
            last = RuntimeError(f"HTTP {r.status_code}")
            if r.status_code in (401, 403, 404):   # 签名过期/无权限，重试无意义
                break
        except httpx.HTTPError as exc:
            last = exc
        if attempt < retries:
            await asyncio.sleep(0.6 * (attempt + 1))
    raise RuntimeError(f"请求失败：{url[:100]}… → {last}")


# ─────────────────────────── 集数发现 ───────────────────────────
async def fetch_episode_index(sess: httpx.AsyncClient, vid: int, timeout: float) -> dict:
    html = (await fetch_bytes(sess, f"{BASE}/video/{vid}/", timeout)).decode("utf-8", "replace")
    info = {"total": 0, "eps": [], "videos": {}, "durations": {}, "title": "", "default_ep": 1}

    m = INIT_JSON_RE.search(html)
    if m:
        try:
            data = json.loads(m.group(1))
        except json.JSONDecodeError:
            data = {}
        tr = data.get("tracking") or {}
        info["title"] = data.get("title") or tr.get("drama_title") or ""
        info["total"] = int(tr.get("total_episode") or 0)
        info["default_ep"] = int(data.get("ep") or 1)
        for ep_str, meta in (data.get("trackingEpisodes") or {}).items():
            try:
                n = int(ep_str)
            except (TypeError, ValueError):
                continue
            meta = meta or {}
            info["videos"][n] = str(meta.get("video_id") or "")
            if meta.get("drama_duration"):
                info["durations"][n] = float(meta["drama_duration"])

    html_eps = sorted({int(x) for x in EPID_RE.findall(html)})
    if html_eps:
        info["eps"] = html_eps
    elif info["total"]:
        info["eps"] = list(range(1, info["total"] + 1))
    elif info["videos"]:
        info["eps"] = sorted(info["videos"])
    if not info["total"]:
        info["total"] = len(info["eps"])
    return info


def parse_ep_arg(text: str | None, total: int) -> list[int]:
    if not text or text.strip().lower() in ("all", "*"):
        return list(range(1, total + 1))
    out: set[int] = set()
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            a, b = part.split("-", 1)
            out.update(range(int(a), int(b) + 1))
        else:
            out.add(int(part))
    return sorted(out)


# ─────────────────────────── 取址 ───────────────────────────
async def shared_method(sess: httpx.AsyncClient, timeout: float) -> str:
    bucket = int(time.time() // 300)
    try:
        j = json.loads(await fetch_bytes(sess, f"{BASE}/m3m/off/{bucket}.json", timeout))
        if j.get("status") == 1 and (j.get("data") or {}).get("method") == "GET":
            return "GET"
    except Exception:
        pass
    return "POST"


async def payload_via_get(sess: httpx.AsyncClient, vid: int, ep: int | None,
                          timeout: float) -> dict:
    import urllib.parse
    bucket = int(time.time() // 1800)
    q = {"kind": "episode" if ep else "video"}
    if ep:
        q["ep"] = ep
    url = f"{BASE}/m3m/play/{vid}/{bucket}.json?" + urllib.parse.urlencode(q)
    j = json.loads(await fetch_bytes(sess, url, timeout))
    if j.get("status") != 1:
        raise RuntimeError(f"共享 GET 未开通：{j.get('msg')!r}")
    return j["data"]


async def payload_via_encrypted(sess: httpx.AsyncClient, vid: int, ep: int | None,
                                timeout: float, token: str | None = None) -> dict:
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF

    def b64u(b: bytes) -> str:
        return base64.urlsafe_b64encode(b).decode().rstrip("=")

    def unb64u(t: str) -> bytes:
        return base64.urlsafe_b64decode(t + "=" * (-len(t) % 4))

    protocol, scope = "dx150-edge-v1", "playback"
    endpoint = f"{BASE}/api/playback/request"

    priv = ec.generate_private_key(ec.SECP256R1())
    client_pub = priv.public_key().public_bytes(
        serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint)

    r = await sess.post(endpoint, json={"v": 1, "type": "hello",
                                        "client_pub": b64u(client_pub)}, timeout=timeout)
    if r.status_code != 200:
        raise RuntimeError(f"握手 HTTP {r.status_code}")
    h = r.json()

    peer = ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), unb64u(h["server_pub"]))
    shared = priv.exchange(ec.ECDH(), peer)
    salt = unb64u(h["salt"])
    info = "\n".join([protocol, scope, h["site"], h["kid"], h["sid"]])

    def derive(direction: str) -> bytes:
        return HKDF(algorithm=hashes.SHA256(), length=32, salt=salt,
                    info=(info + "\n" + direction).encode()).derive(shared)

    req_key, res_key = derive("req"), derive("res")
    path = (f"/api/videos/{vid}/episodes/{ep}/playback" if ep
            else f"/api/videos/{vid}/playback")
    packet = {"request": {"method": "POST", "path": path,
                          "body": base64.b64encode(b"{}").decode(),
                          "content_type": "application/json"}}
    if token:
        packet["authorization"] = "Bearer " + token

    seq = 1
    ts = int(time.time()) + (h["server_time"] - int(time.time()))
    iv = seq.to_bytes(4, "big").rjust(12, b"\x00")
    aad = f"{info}\nreq\n{seq}\n{ts}".encode()
    cipher = AESGCM(req_key).encrypt(iv, json.dumps(packet, separators=(",", ":")).encode(), aad)

    r = await sess.post(endpoint, json={"v": 1, "type": "call", "kid": h["kid"],
                                        "sid": h["sid"], "seq": seq, "ts": ts,
                                        "ciphertext": b64u(cipher)}, timeout=timeout)
    if r.status_code != 200:
        raise RuntimeError(f"业务请求 HTTP {r.status_code}")
    res = r.json()

    if res.get("type") != "result" or res.get("sid") != h["sid"] or res.get("seq") != seq:
        raise RuntimeError("回包关联字段不匹配")
    plain = AESGCM(res_key).decrypt(iv, unb64u(res["ciphertext"]),
                                    f"{info}\nres\n{seq}\n{ts}".encode())
    inner = json.loads(plain)
    data = json.loads(base64.b64decode(inner["body"])).get("data")
    if not data or data.get("manifest_method") != "GET":
        raise RuntimeError("manifest_method != GET")
    return data


async def resolve_payload(sess, vid: int, ep: int | None, timeout: float,
                          force: str = "auto") -> tuple[dict, str]:
    if force in ("auto", "get") and (force == "get" or await shared_method(sess, timeout) == "GET"):
        try:
            return await payload_via_get(sess, vid, ep, timeout), "shared-get"
        except Exception as exc:
            if force == "get":
                raise
            log(f"[!] 共享桶失败（{exc}），改用加密通道")
    return await payload_via_encrypted(sess, vid, ep, timeout), "encrypted"


# ─────────────────────────── 清单 ───────────────────────────
def parse_attrs(line: str) -> dict:
    return {k: v.strip('"') for k, v in ATTR_RE.findall(line)}


def manifest_headers(cdn: dict | None) -> dict:
    cdn = cdn or {}
    if not (cdn.get("m3u8Enabled") and cdn.get("authKey")
            and cdn.get("authValue") and cdn.get("app")):
        return {}
    return {cdn["authKey"]: cdn["authValue"], "x-cdn-app": cdn["app"]}


def asset_headers(cdn: dict | None) -> dict:
    cdn = cdn or {}
    if not (cdn.get("otherEnabled") and cdn.get("authKey")
            and cdn.get("authValue") and cdn.get("app")):
        return {}
    return {cdn["authKey"]: cdn["authValue"], "x-cdn-app": cdn["app"]}


def parse_master(text: str, base: str) -> list[dict]:
    import urllib.parse
    out, pending = [], None
    for raw in text.splitlines():
        line = raw.strip()
        if line.startswith("#EXT-X-STREAM-INF:"):
            pending = parse_attrs(line[18:])
        elif line and not line.startswith("#") and pending is not None:
            pending["uri"] = urllib.parse.urljoin(base, line)
            out.append(pending)
            pending = None
    return out


def parse_media(text: str, base: str) -> tuple[list[dict], float]:
    import urllib.parse
    segs, key, seq, dur, total = [], None, 0, None, 0.0
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#EXT-X-MEDIA-SEQUENCE:"):
            seq = int(line.split(":")[1].strip())
        elif line.startswith("#EXT-X-KEY:"):
            a = parse_attrs(line)
            iv_hex = (a.get("IV") or "").lower().removeprefix("0x")
            key = {"method": (a.get("METHOD") or "").upper(),
                   "uri": urllib.parse.urljoin(base, a["URI"]) if a.get("URI") else "",
                   "iv": bytes.fromhex(iv_hex) if iv_hex else None}
        elif line.startswith("#EXTINF:"):
            try:
                dur = float(line[8:].split(",")[0])
            except ValueError:
                dur = 0.0
        elif not line.startswith("#"):
            idx = len(segs)
            segs.append({"index": idx, "sn": seq + idx, "duration": dur or 0.0,
                         "url": urllib.parse.urljoin(base, line), "key": key})
            total += dur or 0.0
            dur = None
    return segs, total


# ─────────────────────────── 解密 ───────────────────────────
def iv_for(seg: dict) -> bytes:
    key = seg["key"]
    if key and key.get("iv"):
        iv = key["iv"]
        return iv.rjust(16, b"\x00") if len(iv) < 16 else iv[:16]
    return seg["sn"].to_bytes(16, "big")


def decrypt_segment(key: bytes, iv: bytes, data: bytes) -> bytes:
    """在工作线程里跑：AES-128-CBC 裸解 + 去 PKCS#7 + TS 自检。"""
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    if len(data) % 16:
        raise RuntimeError(f"密文长度 {len(data)} 不是 16 的倍数")
    dec = Cipher(algorithms.AES(key), modes.CBC(iv)).decryptor()
    plain = dec.update(data) + dec.finalize()
    n = plain[-1] if plain else 0
    if 1 <= n <= 16 and plain[-n:] == bytes([n]) * n:
        plain = plain[:-n]
    return plain


def ts_sync_ratio(data: bytes, packet: int = TS_PACKET) -> float:
    total = len(data) // packet
    if total <= 0:
        return 0.0
    hits = sum(1 for i in range(0, total * packet, packet) if data[i] == SYNC)
    return hits / total


# ─────────────────────────── 单集下载 ───────────────────────────
async def rip_episode(sess: httpx.AsyncClient, vid: int, ep: int | None,
                      args, out_file: Path, pool: ThreadPoolExecutor) -> float:
    payload, channel = await resolve_payload(sess, vid, ep, args.timeout, args.channel)
    real_ep = int(payload.get("ep") or ep or 1)
    streams = payload.get("streams") or {}
    m3u8 = (streams.get("hevc") if args.hevc and streams.get("hevc") else None) \
        or streams.get("main") or payload.get("video_url")
    if not m3u8:
        raise RuntimeError("回包没有播放地址")

    log(f"[*] ep{real_ep}：{channel} 通道，票据剩 "
        f"{(int(payload.get('timestamp') or 0) - time.time()) / 60:.0f} 分钟")

    hdr = manifest_headers(payload.get("cdn"))
    text = (await fetch_bytes(sess, m3u8, args.timeout, hdr)).decode("utf-8", "replace")
    levels = parse_master(text, m3u8)
    if levels:
        levels.sort(key=lambda x: int(x.get("BANDWIDTH") or 0), reverse=True)
        pick = args.variant if args.variant is not None else 0
        if not 0 <= pick < len(levels):
            raise RuntimeError(f"--variant 越界（0..{len(levels) - 1}）")
        m3u8 = levels[pick]["uri"]
        text = (await fetch_bytes(sess, m3u8, args.timeout, hdr)).decode("utf-8", "replace")

    segs, total = parse_media(text, m3u8)
    if not segs:
        raise RuntimeError("清单里没有分片")
    encrypted = bool(segs[0]["key"] and segs[0]["key"]["method"] == "AES-128")

    start, end = 0, len(segs) - 1
    if args.time_start is not None:
        acc = 0.0
        for s in segs:
            if acc + s["duration"] > args.time_start:
                start = s["index"]
                break
            acc += s["duration"]
    if args.time_end is not None:
        acc = 0.0
        for s in segs:
            acc += s["duration"]
            if acc >= args.time_end:
                end = s["index"]
                break
    if args.limit:
        end = min(end, start + args.limit - 1)
    todo = segs[start:end + 1]

    log(f"    清单 {len(segs)} 片 / {total:.1f}s，"
        f"{'AES-128' if encrypted else '明文'}，本次下 #{start}~#{end}（{len(todo)} 片）")

    key_cache: dict[str, bytes] = {}
    key_lock = asyncio.Lock()
    seg_hdr = asset_headers(payload.get("cdn"))
    sem = asyncio.Semaphore(max(1, args.workers))
    loop = asyncio.get_running_loop()

    async def get_key(k: dict) -> bytes:
        uri = k["uri"]
        async with key_lock:
            if uri in key_cache:
                return key_cache[uri]
            raw = await fetch_bytes(sess, uri, args.timeout, seg_hdr)
            key_cache[uri] = raw
        return raw

    async def fetch_one(seg: dict) -> bytes:
        async with sem:
            data = await fetch_bytes(sess, seg["url"], args.timeout, seg_hdr)
        if not encrypted:
            return data
        key = await get_key(seg["key"])
        plain = await loop.run_in_executor(pool, decrypt_segment, key, iv_for(seg), data)
        if ts_sync_ratio(plain) < 0.9:
            raise RuntimeError(f"第 {seg['index']} 片解密后不是有效 TS")
        return plain

    out_file.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    started = time.time()
    window = max(args.workers * 2, 4)      # 在途任务上限，控制内存峰值
    pending: dict[int, asyncio.Task] = {}

    def report(i0: int) -> None:
        done = i0 - start + 1
        speed = written / max(1e-6, time.time() - started)
        print(f"\r    进度 {done}/{len(todo)}  {human_bytes(written)}  "
              f"{human_bytes(speed)}/s   ", end="", flush=True)

    try:
        with out_file.open("wb") as fh:
            for seg in todo:
                pending[seg["index"]] = asyncio.create_task(fetch_one(seg))
                while len(pending) >= window:
                    i0 = min(pending)
                    chunk = await pending.pop(i0)
                    fh.write(chunk)
                    written += len(chunk)
                    report(i0)
            while pending:
                i0 = min(pending)
                chunk = await pending.pop(i0)
                fh.write(chunk)
                written += len(chunk)
                report(i0)
    except BaseException:
        for task in pending.values():
            task.cancel()
        await asyncio.gather(*pending.values(), return_exceptions=True)
        out_file.unlink(missing_ok=True)       # 失败不留半成品
        raise
    finally:
        print()

    size = out_file.stat().st_size
    with out_file.open("rb") as fh:
        head = fh.read(TS_PACKET * 200)
    ratio = ts_sync_ratio(head)
    log(f"[✓] ep{real_ep} → {out_file.name}  {human_bytes(size)}  "
        f"{size // TS_PACKET} 包  同步率 {ratio * 100:.1f}%")
    return ratio


# ─────────────────────────── 主流程 ───────────────────────────
async def run(args) -> int:
    vid = args.video_id
    workers = max(1, args.workers)
    pool = ThreadPoolExecutor(max_workers=max(2, (os.cpu_count() or 4)))

    async with make_session(vid, workers) as sess:
        index = await fetch_episode_index(sess, vid, args.timeout)
        title = index["title"] or str(vid)
        log(f"[*] 作品 {vid}：{title}")
        log(f"[*] 集数 {index['total']}" + (
            f"，总时长约 {sum(index['durations'].values()) / 60:.0f} 分钟"
            if index["durations"] else ""))

        if args.list:
            for n in index["eps"]:
                d = index["durations"].get(n)
                v = index["videos"].get(n)
                log(f"     ep{n:<4}" + (f"{d:7.0f}s" if d else "       ")
                    + (f"  video_id={v}" if v else ""))
            return 0

        ep_arg = "all" if args.all else args.ep
        if ep_arg is None:
            eps: list[int | None] = [None]
            wanted = [int(index.get("default_ep") or 1)]
        else:
            if not index["total"]:
                raise SystemExit("无法确定集数，请显式给 --ep N")
            eps = parse_ep_arg(ep_arg, index["total"])
            wanted = list(eps)
            over = [e for e in eps if e > index["total"]]
            if over:
                raise SystemExit(f"集数越界：{over}（共 {index['total']} 集）")

        folder = Path(args.out_dir) / safe_name(title, str(vid))
        folder.mkdir(parents=True, exist_ok=True)
        log(f"[*] 输出目录：{folder.resolve()}")

        meta_path = folder / "_meta.json"
        meta_path.write_text(json.dumps({
            "video_id": vid, "title": title, "total_episode": index["total"],
            "episodes": index["eps"], "durations": index["durations"],
            "video_ids": index["videos"], "source": BASE,
        }, ensure_ascii=False, indent=2), encoding="utf-8")

        rc = 0
        for i, ep in enumerate(eps, 1):
            real = wanted[i - 1] if wanted else 1
            out_file = folder / f"{real:03d}.ts"
            if out_file.exists() and out_file.stat().st_size > 0 and not args.force:
                with out_file.open("rb") as fh:
                    if ts_sync_ratio(fh.read(TS_PACKET * 10)) > 0.9:
                        log(f"[=] ep{real} 已存在，跳过（--force 覆盖）")
                        continue
            if len(eps) > 1:
                log(f"\n===== [{i}/{len(eps)}] ep{real} =====")
            try:
                ratio = await rip_episode(sess, vid, ep, args, out_file, pool)
                if ratio <= 0.9:
                    rc = 1
                elif args.mp4:
                    await asyncio.to_thread(to_mp4, out_file)
            except Exception as exc:
                log(f"[x] ep{real} 失败：{exc}")
                rc = 1
                if not args.keep_going and len(eps) > 1:
                    log("[!] 已中止（--keep-going 继续）")
                    break
        return rc


def to_mp4(ts_path: Path) -> None:
    ff = shutil.which("ffmpeg")
    if not ff:
        log("[!] 没找到 ffmpeg，跳过 --mp4")
        return
    mp4 = ts_path.with_suffix(".mp4")
    cmd = [ff, "-y", "-i", str(ts_path), "-c", "copy", "-bsf:a", "aac_adtstoasc", str(mp4)]
    if subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
        log(f"[✓] {mp4.name}  {human_bytes(mp4.stat().st_size)}")
    else:
        log("[!] ffmpeg 失败（.ts 可直接播）")


def main() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

    ap = argparse.ArgumentParser(description="作品 id + 集数 → 解密 .ts（asyncio 版）")
    ap.add_argument("video_id", type=int)
    ap.add_argument("--ep", default=None, help="'3' / '1-5' / '1,3,7' / 'all'")
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--list", action="store_true", help="只列集数")
    ap.add_argument("--out-dir", default="videos", help="输出根目录（默认 videos/）")
    ap.add_argument("--workers", type=int, default=8, help="并发数（默认 8）")
    ap.add_argument("--limit", type=int, default=0, help="只下前 N 片（试跑）")
    ap.add_argument("--time-start", type=float, default=None)
    ap.add_argument("--time-end", type=float, default=None)
    ap.add_argument("--timeout", type=float, default=30.0)
    ap.add_argument("--hevc", action="store_true")
    ap.add_argument("--variant", type=int, default=None)
    ap.add_argument("--channel", choices=["auto", "get", "enc"], default="auto")
    ap.add_argument("--force", action="store_true", help="覆盖已存在的集")
    ap.add_argument("--mp4", action="store_true")
    ap.add_argument("--keep-going", action="store_true")
    args = ap.parse_args()

    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
