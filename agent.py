#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""paramon-lite agent: 单节点的 Paramon 风格实时采集 + Web 单体窗口。

纯标准库实现，兼容 Python 3.6 (CentOS 7)。
采集项对应 Paramon 手册图 6.1.3-1 的“实时单体窗口”：
  CPU ALL / CPU SYWA / CPU 有效计算比例(无 perf 时为 N/A)
  内存使用率 / 内存读速率 / 内存写速率 / SWAP 实时与使用率
  磁盘读/写速率 / NFS 读/写速率 / 网络收/发速率 / IB 收/发速率
附带：每核 CPU、Top 进程、Slurm + LSF 作业。
"""
import gzip
import json
import os
import random
import re
import socket
import subprocess
import threading
import time
import urllib.request
from urllib.parse import urlparse, parse_qs, urlencode
from collections import deque
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import ThreadingMixIn

HOST = socket.gethostname()
PORT = int(os.environ.get("PARAMON_LITE_PORT", "18080"))
INTERVAL = 1.0
HISTORY_LEN = 900  # 15 分钟 @1s
# 推送模式：节点只采集、每秒把快照 POST 到 PARAMON_PUSH 指向的聚合端，不监听端口
PUSH_URL = os.environ.get("PARAMON_PUSH", "").strip().rstrip("/")
# VictoriaMetrics 数据源模式：聚合端向 VM 查询全集群指标，节点上无需 agent
VM_URL = os.environ.get("PARAMON_VM_URL", "").strip().rstrip("/")
JOBS_INTERVAL = float(os.environ.get("PARAMON_JOBS_INTERVAL", "2.0"))

CLK_TCK = os.sysconf("SC_CLK_TCK")
PAGE_KB = os.sysconf("SC_PAGE_SIZE") // 1024

# Paramon 手册给的显示上限
LIMITS = {
    "mem_used": 100.0,      # %
    "mem_rw": 100.0 * 1024, # MB/s (100GB/s)
    "swap": 100.0,          # %
    "cpu": 100.0,           # %
    "disk": 100.0,          # MB/s
    "nfs": 100.0,           # MB/s
    "net": 120.0,           # MB/s
    "ib": 1500.0,           # MB/s
}

LSF_BIN = "/data/lsf/10.1/linux3.10-glibc2.17-x86_64/bin"
LSF_ENV = {
    "LSF_ENVDIR": "/data/lsf/conf",
    "LSF_SERVERDIR": "/data/lsf/10.1/linux3.10-glibc2.17-x86_64/etc",
    "PATH": LSF_BIN + ":" + os.environ.get("PATH", "/usr/bin:/bin"),
}


def _read(path, default=""):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return default


def read_cpu_times():
    """returns ({'cpu': tuple, 'cpu0': tuple...}) of (user,nice,sys,idle,iowait,irq,softirq,steal)"""
    out = {}
    for line in _read("/proc/stat").splitlines():
        if not line.startswith("cpu"):
            continue
        parts = line.split()
        name = parts[0]
        vals = [int(x) for x in parts[1:9]]
        while len(vals) < 8:
            vals.append(0)
        out[name] = tuple(vals)
    return out


def cpu_pcts(cur, prev):
    """delta → all%, sywa%"""
    if prev is None:
        return None, None
    d = [max(0, c - p) for c, p in zip(cur, prev)]
    total = sum(d)
    if total <= 0:
        return 0.0, 0.0
    idle = d[3]
    sywa = d[2] + d[4]  # sys + iowait，同 Paramon CPU(sywa)%
    return (total - idle) * 100.0 / total, sywa * 100.0 / total


def read_meminfo():
    d = {}
    for line in _read("/proc/meminfo").splitlines():
        parts = line.split()
        if len(parts) >= 2:
            d[parts[0].rstrip(":")] = int(parts[1])
    return d


def read_vmstat_io():
    d = {}
    for line in _read("/proc/vmstat").splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] in ("pgpgin", "pgpgout"):
            d[parts[0]] = int(parts[1])
    return d.get("pgpgin", 0), d.get("pgpgout", 0)


def _is_whole_disk(name):
    if name.startswith(("loop", "ram", "sr", "dm-", "md", "vd")):
        return False
    # sda / sdb / nvme0n1 等整盘，排除 sda1 分区
    if re.match(r"^sd[a-z]+$", name):
        return True
    if re.match(r"^nvme\d+n\d+$", name):
        return True
    if re.match(r"^hd[a-z]+$", name):
        return True
    return False


def read_diskstats():
    """returns {dev: (sectors_read, sectors_written, io_ticks_ms)}"""
    out = {}
    for line in _read("/proc/diskstats").splitlines():
        parts = line.split()
        if len(parts) < 14:
            continue
        name = parts[2]
        if not _is_whole_disk(name):
            continue
        out[name] = (int(parts[5]), int(parts[9]), int(parts[12]))
    return out


def read_netdev():
    out = {}
    lines = _read("/proc/net/dev").splitlines()
    for line in lines[2:]:
        if ":" not in line:
            continue
        name, data = line.split(":", 1)
        name = name.strip()
        if name == "lo" or name.startswith(("veth", "docker", "br-", "virbr")):
            continue
        parts = data.split()
        if len(parts) < 16:
            continue
        out[name] = (int(parts[0]), int(parts[8]))  # rx_bytes, tx_bytes
    return out


def read_nfs():
    """returns (read_bytes, write_bytes) summed over nfs mounts"""
    rb = wb = 0
    blocks = _read("/proc/self/mountstats").split("device ")
    for b in blocks:
        head = b.split("\n", 1)[0]
        if "with fstype nfs" not in head:
            continue
        for line in b.splitlines():
            line = line.strip()
            if line.startswith("bytes:"):
                p = line.split()
                # bytes: <read> <read_pkts> <read_errs> <read_reqs> <write> ...
                try:
                    rb += int(p[1])
                    wb += int(p[4])
                except (IndexError, ValueError):
                    pass
                break
    return rb, wb


def read_ib():
    """returns (rx_bytes, tx_bytes) summed over all IB ports (data is 4-byte words)"""
    rx = tx = 0
    base = "/sys/class/infiniband"
    try:
        hcas = os.listdir(base)
    except OSError:
        return 0, 0
    for h in hcas:
        pdir = os.path.join(base, h, "ports")
        try:
            ports = os.listdir(pdir)
        except OSError:
            continue
        for p in ports:
            c = os.path.join(pdir, p, "counters")
            try:
                with open(os.path.join(c, "port_rcv_data")) as f:
                    rx += int(f.read().strip()) * 4
                with open(os.path.join(c, "port_xmit_data")) as f:
                    tx += int(f.read().strip()) * 4
            except (OSError, ValueError):
                pass
    return rx, tx


def read_rapl_power():
    """returns watts and cumulative energy (uj), None if unavailable"""
    base = "/sys/class/powercap"
    try:
        names = [n for n in os.listdir(base) if n.startswith("intel-rapl:") and ":" in n]
    except OSError:
        return None
    total = 0
    for n in sorted(names):
        p = os.path.join(base, n, "energy_uj")
        try:
            with open(p) as f:
                total += int(f.read().strip())
        except (OSError, ValueError):
            pass
    return total if total > 0 else None


def read_temp():
    vals = []
    base = "/sys/class/thermal"
    try:
        zones = [z for z in os.listdir(base) if z.startswith("thermal_zone")]
    except OSError:
        return None
    for z in zones:
        t = _read(os.path.join(base, z, "temp")).strip()
        try:
            vals.append(int(t) / 1000.0)
        except ValueError:
            pass
    return max(vals) if vals else None


def read_load_uptime():
    load = os.getloadavg()
    up = 0.0
    for line in _read("/proc/uptime").split():
        try:
            up = float(line)
        except ValueError:
            pass
    return load, up


def read_procs(prev_cpu, dt):
    """top processes by CPU%, returns list of dict; prev_cpu: {pid: ticks}"""
    cur = {}
    info = {}
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        pid = int(name)
        try:
            with open("/proc/%d/stat" % pid) as f:
                s = f.read()
            rp = s.rfind(")")
            comm = s[s.find("(") + 1:rp]
            rest = s[rp + 2:].split()
            utime = int(rest[11]) + int(rest[12])  # utime + stime
            state = rest[0]
            proc_core = int(rest[36]) if len(rest) > 36 else -1
            cur[pid] = utime
            if prev_cpu is not None and pid in prev_cpu and dt > 0:
                d = utime - prev_cpu[pid]
                if d >= 0:
                    cpu = d * 100.0 / (CLK_TCK * dt)
                else:
                    cpu = 0.0
            else:
                cpu = 0.0
            cmd = _read("/proc/%d/cmdline" % pid).replace("\0", " ").strip()
            if not cmd:
                cmd = comm
            uid = -1
            try:
                st = os.stat("/proc/%d" % pid)
                uid = st.st_uid
            except OSError:
                pass
            info[pid] = {
                "pid": pid,
                "name": comm,
                "cmd": cmd[:120],
                "user": _uid_name(uid),
                "cpu": round(cpu, 2),
                "mem_mb": 0.0,
                "state": state,
                "core": proc_core,
            }
            try:
                with open("/proc/%d/statm" % pid) as f:
                    pages = int(f.read().split()[1])
                info[pid]["mem_mb"] = round(pages * PAGE_KB / 1024.0, 1)
            except (OSError, ValueError, IndexError):
                pass
        except (OSError, ValueError, IndexError):
            continue
    procs = sorted(info.values(), key=lambda x: x["cpu"], reverse=True)[:15]
    return procs, cur, info


_uid_cache = {}


def _uid_name(uid):
    if uid < 0:
        return "?"
    if uid in _uid_cache:
        return _uid_cache[uid]
    name = str(uid)
    for line in _read("/etc/passwd").splitlines():
        p = line.split(":")
        if len(p) >= 3 and p[2].isdigit() and int(p[2]) == uid:
            name = p[0]
            break
    _uid_cache[uid] = name
    return name


def _run(cmd, env=None, timeout=5):
    try:
        p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                           timeout=timeout, env=env,
                           universal_newlines=True)
        return p.stdout
    except Exception:
        return ""


def _node_in_nodelist(host, nodelist):
    """精确判断主机是否在 Slurm nodelist 中（支持逗号分隔与 a[01-10,15] 压缩写法），
    避免 node10 误匹配 node100/node105 这类前缀相同的主机名。"""
    for part in (nodelist or "").split(","):
        part = part.strip()
        if not part:
            continue
        m = re.match(r"^(.*)\[([^\]]+)\]$", part)
        if not m:
            if part == host:
                return True
            continue
        prefix, ranges = m.group(1), m.group(2)
        for rg in ranges.split(","):
            rg = rg.strip()
            if "-" in rg:
                a, b = rg.split("-", 1)
                if a.isdigit() and b.isdigit():
                    width = len(a)
                    for i in range(int(a), int(b) + 1):
                        if prefix + str(i).zfill(width) == host:
                            return True
                elif len(a) == 1 and len(b) == 1:
                    for c in range(ord(a), ord(b) + 1):
                        if prefix + chr(c) == host:
                            return True
            elif prefix + rg == host:
                return True
    return False


def query_slurm_jobs(host):
    sq = "/opt/slurm/current/bin/squeue" if os.path.exists("/opt/slurm/current/bin/squeue") else "squeue"
    out = _run([sq, "-h", "-w", host, "-o", "%i|%u|%j|%T|%N|%C|%l|%M|%S|%Q"])
    jobs = []
    for line in out.splitlines():
        parts = line.split("|")
        if len(parts) < 9:
            continue
        nodes = parts[4]
        if not _node_in_nodelist(host, nodes):
            continue
        jobs.append({
            "sched": "slurm",
            "jobid": parts[0], "user": parts[1], "name": parts[2],
            "state": parts[3], "nodes": nodes, "cpus": parts[5],
            "time_limit": parts[6], "time": parts[7], "start": parts[8],
        })
    return jobs


def _expand_nodelist(nodelist):
    """把 Slurm 压缩 nodelist（如 phy[01-08,10],gpu08）展开成主机名列表。"""
    out = []
    for part in (nodelist or "").split(","):
        part = part.strip()
        if not part:
            continue
        m = re.match(r"^(.*)\[([^\]]+)\]$", part)
        if not m:
            out.append(part)
            continue
        prefix, ranges = m.group(1), m.group(2)
        for rg in ranges.split(","):
            rg = rg.strip()
            if "-" in rg:
                a, b = rg.split("-", 1)
                if a.isdigit() and b.isdigit():
                    w = len(a)
                    for i in range(int(a), int(b) + 1):
                        out.append(prefix + str(i).zfill(w))
                elif len(a) == 1 and len(b) == 1:
                    for c in range(ord(a), ord(b) + 1):
                        out.append(prefix + chr(c))
            elif rg:
                out.append(prefix + rg)
    return out


def query_slurm_all_jobs():
    """一次 squeue 取回全部 RUNNING/COMPLETING 作业（聚合端单进程查询，避免每节点起子进程）。"""
    sq = "/opt/slurm/current/bin/squeue" if os.path.exists("/opt/slurm/current/bin/squeue") else "squeue"
    out = _run([sq, "-h", "-o", "%i|%u|%j|%T|%N|%C|%l|%M|%S|%Q", "-t", "RUNNING,COMPLETING"], timeout=8)
    jobs = []
    for line in out.splitlines():
        parts = line.split("|")
        if len(parts) < 9:
            continue
        jobs.append({
            "sched": "slurm",
            "jobid": parts[0], "user": parts[1], "name": parts[2],
            "state": parts[3], "nodes": parts[4], "cpus": parts[5],
            "time_limit": parts[6], "time": parts[7], "start": parts[8],
        })
    return jobs


def query_lsf_jobs(host):
    bjobs = os.path.join(LSF_BIN, "bjobs")
    if not os.path.exists(bjobs):
        return []
    out = _run([bjobs, "-o", "jobid stat user job_name exec_host submit_time",
                "-u", "all"], env=LSF_ENV)
    jobs = []
    for line in out.splitlines()[1:]:
        parts = line.split()
        if len(parts) < 5:
            continue
        if parts[1] == "No" or "unfinished" in line.lower():
            continue
        exec_host = parts[4]
        hosts = []
        for h in exec_host.split(","):
            h = h.split(":")[0].lstrip("0123456789")
            h = h.strip("*")
            if h:
                hosts.append(h)
        if hosts and host not in hosts:
            continue
        cm = re.match(r"^(\d+)\*", exec_host)
        jobs.append({
            "sched": "lsf",
            "jobid": parts[0], "state": parts[1], "user": parts[2],
            "name": parts[3], "nodes": exec_host,
            "cpus": cm.group(1) if cm else "1", "time_limit": "", "time": "",
            "start": " ".join(parts[5:]) if len(parts) > 5 else "",
        })
    return jobs


class Sampler(threading.Thread):
    def __init__(self):
        threading.Thread.__init__(self, daemon=True)
        self.lock = threading.Lock()
        self.history = deque(maxlen=HISTORY_LEN)
        self.latest = {}
        self.cores = []
        self.procs = []
        self.jobs = []
        self.last_sample_ts = 0.0

    def run(self):
        prev_cpu = None
        prev_disk = None
        prev_net = None
        prev_nfs = None
        prev_ib = None
        prev_io = None
        prev_rapl = None
        prev_rapl_ts = None
        prev_proc_ticks = None
        prev_ts = None
        prev_jobs_ts = 0.0
        cpuinfo = _read("/proc/cpuinfo")
        m = re.search(r"model name\s*:\s*(.+)", cpuinfo)
        model = m.group(1).strip() if m else "unknown"
        freq_m = re.search(r"cpu MHz\s*:\s*([\d.]+)", cpuinfo)
        freq = float(freq_m.group(1)) if freq_m else 2100.0
        ncores = os.cpu_count() or 1
        # 峰值 Gflops 估算：AVX-512 16 FP64 FLOP/cycle/core
        peak_gflops = round(ncores * (freq / 1000.0) * 16.0, 1)
        mem_total_kb = 0
        while True:
            t0 = time.monotonic()
            now = time.time()
            dt = (now - prev_ts) if prev_ts else None

            ct = read_cpu_times()
            cpu_all, cpu_sywa = cpu_pcts(ct.get("cpu"), prev_cpu.get("cpu") if prev_cpu else None)

            # per-core
            cores = []
            for k, v in ct.items():
                if k == "cpu":
                    continue
                idx = int(k[3:]) if k[3:].isdigit() else -1
                a, s = cpu_pcts(v, prev_cpu.get(k) if prev_cpu else None)
                cores.append({"core": idx, "all": round(a or 0.0, 1), "sywa": round(s or 0.0, 1)})
            cores.sort(key=lambda x: x["core"])

            mi = read_meminfo()
            mem_total = mi.get("MemTotal", 0)
            mem_avail = mi.get("MemAvailable")
            if mem_avail is None:
                mem_avail = mi.get("MemFree", 0) + mi.get("Buffers", 0) + mi.get("Cached", 0)
            mem_used_pct = (mem_total - mem_avail) * 100.0 / mem_total if mem_total else 0.0
            swap_total = mi.get("SwapTotal", 0)
            swap_free = mi.get("SwapFree", 0)
            swap_used_pct = (swap_total - swap_free) * 100.0 / swap_total if swap_total else 0.0

            pgin, pgout = read_vmstat_io()
            if prev_io and dt:
                mem_r = (pgin - prev_io[0]) / 1024.0 / dt
                mem_w = (pgout - prev_io[1]) / 1024.0 / dt
            else:
                mem_r = mem_w = 0.0
            prev_io = (pgin, pgout)

            disk = read_diskstats()
            if prev_disk and dt:
                sr = sum(v[0] for v in disk.values()) - sum(prev_disk.get(k, (0, 0, 0))[0] for k in disk)
                sw = sum(v[1] for v in disk.values()) - sum(prev_disk.get(k, (0, 0, 0))[1] for k in disk)
                ticks = sum(v[2] for v in disk.values()) - sum(prev_disk.get(k, (0, 0, 0))[2] for k in disk)
                disk_r = sr * 512 / 1048576.0 / dt
                disk_w = sw * 512 / 1048576.0 / dt
                disk_util = min(100.0, ticks / (dt * 1000.0) * 100.0)
            else:
                disk_r = disk_w = disk_util = 0.0
            prev_disk = disk

            net = read_netdev()
            if prev_net and dt:
                rx = sum(v[0] for v in net.values()) - sum(prev_net.get(k, (0, 0))[0] for k in net)
                tx = sum(v[1] for v in net.values()) - sum(prev_net.get(k, (0, 0))[1] for k in net)
                net_r = max(0.0, rx) / 1048576.0 / dt
                net_s = max(0.0, tx) / 1048576.0 / dt
            else:
                net_r = net_s = 0.0
            prev_net = net

            nfs = read_nfs()
            if prev_nfs and dt:
                nfs_r = max(0, nfs[0] - prev_nfs[0]) / 1048576.0 / dt
                nfs_w = max(0, nfs[1] - prev_nfs[1]) / 1048576.0 / dt
            else:
                nfs_r = nfs_w = 0.0
            prev_nfs = nfs

            ib = read_ib()
            if prev_ib and dt:
                ib_r = max(0, ib[0] - prev_ib[0]) / 1048576.0 / dt
                ib_s = max(0, ib[1] - prev_ib[1]) / 1048576.0 / dt
            else:
                ib_r = ib_s = 0.0
            prev_ib = ib

            rapl = read_rapl_power()
            power = None
            if rapl is not None:
                if prev_rapl is not None and prev_rapl_ts and now > prev_rapl_ts:
                    e = rapl - prev_rapl
                    if e < 0:
                        e += 2 ** 32
                    power = round(e / 1e6 / (now - prev_rapl_ts), 1)
                prev_rapl = rapl
                prev_rapl_ts = now

            load, uptime = read_load_uptime()
            procs, proc_ticks, _ = read_procs(prev_proc_ticks, dt or 0)
            prev_proc_ticks = proc_ticks

            # map top process name onto its core
            core_proc = {}
            for p in procs:
                c = p.get("core", -1)
                if c >= 0 and c not in core_proc and p["cpu"] > 1:
                    core_proc[c] = {"name": p["name"], "user": p["user"], "pid": p["pid"]}

            sample = {
                "ts": round(now, 2),
                "host": HOST,
                "cpu_all": round(cpu_all or 0.0, 1),
                "cpu_sywa": round(cpu_sywa or 0.0, 1),
                "cpu_eff": None,
                "cpu_peak_gflops": peak_gflops,
                "cpu_model": model,
                "ncores": ncores,
                "mem_used": round(mem_used_pct, 1),
                "mem_used_gb": round((mem_total - mem_avail) / 1048576.0, 1),
                "mem_total_gb": round(mem_total / 1048576.0, 1),
                "swap_used": round(swap_used_pct, 1),
                "swap_total_gb": round(swap_total / 1048576.0, 1),
                "mem_read": round(mem_r, 1),
                "mem_write": round(mem_w, 1),
                "disk_read": round(disk_r, 2),
                "disk_write": round(disk_w, 2),
                "disk_util": round(disk_util, 1),
                "nfs_read": round(nfs_r, 2),
                "nfs_write": round(nfs_w, 2),
                "net_recv": round(net_r, 2),
                "net_send": round(net_s, 2),
                "ib_recv": round(ib_r, 2),
                "ib_send": round(ib_s, 2),
                "power": power,
                "temp": read_temp(),
                "load1": round(load[0], 2),
                "load5": round(load[1], 2),
                "load15": round(load[2], 2),
                "uptime": round(uptime, 0),
            }
            if sample["mem_read"] < 0:
                sample["mem_read"] = 0.0
            if sample["mem_write"] < 0:
                sample["mem_write"] = 0.0

            with self.lock:
                self.history.append(sample)
                self.latest = sample
                self.cores = [dict(c, proc=core_proc.get(c["core"])) for c in cores]
                self.procs = procs
                self.last_sample_ts = now
                if now - prev_jobs_ts >= JOBS_INTERVAL:
                    try:
                        self.jobs = query_slurm_jobs(HOST) + query_lsf_jobs(HOST)
                    except Exception:
                        pass
                    prev_jobs_ts = now

            prev_cpu = ct
            prev_ts = now
            elapsed = time.monotonic() - t0
            time.sleep(max(0.1, INTERVAL - elapsed))

    def snapshot(self, n=180):
        with self.lock:
            hist = list(self.history)
            recent = hist[-n:]
            return {
                "host": HOST,
                "limits": LIMITS,
                "latest": self.latest,
                "cores": self.cores,
                "procs": self.procs,
                "jobs": self.jobs,
                "recent": recent,
                "history_len": len(hist),
            }

    def get_history(self):
        with self.lock:
            return {"samples": list(self.history), "limits": LIMITS}


class DemoCluster(object):
    """1000 节点演示集群（真实节点混入其中），用于验证节点墙的规模与交互。"""

    def __init__(self, n_compute=994):
        random.seed(42)
        self.nodes = []
        self._mk("mgr", 2)
        self._mk("io", 4)
        self._mk("compute", n_compute)
        self._last_step = time.time()
        t = threading.Thread(target=self._loop, daemon=True)
        t.start()

    def _mk(self, typ, count):
        for i in range(count):
            if typ == "compute":
                name = "compute%04d" % (i + 1)
            else:
                name = "%s%02d" % (typ, i + 1)
            n = {
                "name": name, "type": typ,
                "cpu": random.uniform(0.5, 2.5),
                "sywa": random.uniform(0.5, 4.0),
                "mem": random.uniform(15, 55),
                "swap": random.uniform(0, 12) if random.random() < 0.08 else 0.0,
                "disk_r": 0.0, "disk_w": 0.0,
                "net_r": random.uniform(0, 0.05), "net_s": random.uniform(0, 0.05),
                "ib_r": random.uniform(0, 0.1), "ib_s": random.uniform(0, 0.1),
                "mem_r": random.uniform(0, 5), "mem_w": random.uniform(0, 5),
                "gpu": None,
                "jobs": 0,
                "state": "idle",
                "ncores": 20,
                "cores": [int(random.uniform(0, 3)) for _ in range(20)],
                "hist": [round(random.uniform(0.5, 2.5), 1) for _ in range(20)],
                "_job_left": 0, "_offline_left": 0, "_down": 0, "_busy": 0.0,
            }
            if typ == "compute" and random.random() < 0.04:
                n["gpu"] = random.uniform(0, 5)
            if typ == "io":
                n["ib_r"] = random.uniform(1, 40); n["ib_s"] = random.uniform(1, 40)
                n["disk_w"] = random.uniform(5, 60); n["disk_r"] = random.uniform(0, 10)
            self.nodes.append(n)

    def _loop(self):
        while True:
            time.sleep(1.0)
            self.step()

    def step(self):
        for n in self.nodes:
            # 离线节点
            if n["_offline_left"] > 0:
                n["_offline_left"] -= 1
                n["_down"] += 1
                n["state"] = "offline"
                n["cpu"] = 0.0; n["sywa"] = 0.0
                n["hist"] = [0.0] * 20
                continue
            if n["state"] == "offline":
                n["_down"] = 0
                n["state"] = "idle"
            if n["_offline_left"] == 0 and n["_down"] == 0 and random.random() < 0.00008:
                n["_offline_left"] = random.randint(5, 25)
                n["state"] = "offline"; n["_down"] = 1
                n["hist"] = [0.0] * 20
                continue

            # 作业开始/结束
            if n["_job_left"] > 0:
                n["_job_left"] -= 1
                if n["_job_left"] == 0:
                    n["jobs"] = 0
            elif random.random() < (0.006 if n["type"] == "compute" else 0.002):
                n["_job_left"] = random.randint(20, 180)
                n["jobs"] = random.randint(1, 3)
                n["_busy"] = random.uniform(0.75, 0.99)
                n["_job_cores"] = random.choice([2, 4, 8, 16, 20])
            busy = n["_job_left"] > 0
            target_cpu = (n["_busy"] * 100) if busy else random.uniform(0.3, 3.0)
            n["cpu"] += (target_cpu - n["cpu"]) * 0.35 + random.uniform(-1.5, 1.5)
            n["cpu"] = max(0.0, min(100.0, n["cpu"]))
            n["sywa"] = max(0.2, min(n["cpu"], n["sywa"] + random.uniform(-1.2, 1.2) + (0.15 if busy else 0)))
            n["mem"] = max(5.0, min(99.0, n["mem"] + random.uniform(-0.3, 0.3) + (2.0 if busy else -0.2)))
            if random.random() < 0.00025:
                n["swap"] = random.uniform(0, 15)
            elif n["swap"] > 0:
                n["swap"] = max(0.0, n["swap"] - 0.25)
            if busy:
                n["disk_w"] = max(0.0, n["disk_w"] + random.uniform(-8, 10))
                n["disk_r"] = max(0.0, n["disk_r"] + random.uniform(-4, 5))
                n["net_r"] = max(0.0, n["net_r"] + random.uniform(-0.5, 0.7))
                n["net_s"] = max(0.0, n["net_s"] + random.uniform(-0.5, 0.7))
                n["ib_r"] = max(0.0, n["ib_r"] + random.uniform(-12, 14))
                n["ib_s"] = max(0.0, n["ib_s"] + random.uniform(-12, 14))
                n["mem_r"] = max(0.0, n["mem_r"] + random.uniform(-20, 24))
                n["mem_w"] = max(0.0, n["mem_w"] + random.uniform(-20, 24))
                if n["gpu"] is not None:
                    n["gpu"] = min(100.0, max(0.0, n["gpu"] + (95 - n["gpu"]) * 0.3 + random.uniform(-3, 3)))
            else:
                n["disk_w"] *= 0.6; n["disk_r"] *= 0.6
                n["net_r"] *= 0.8; n["net_s"] *= 0.8
                n["ib_r"] *= 0.8; n["ib_s"] *= 0.8
                n["mem_r"] *= 0.7; n["mem_w"] *= 0.7
                if n["gpu"] is not None:
                    n["gpu"] = max(0.0, n["gpu"] * 0.7)
            n["hist"].append(round(n["cpu"], 1))
            if len(n["hist"]) > 20:
                n["hist"] = n["hist"][-20:]
            # 每核使用率：按总 CPU 分配忙核数
            nc = n["ncores"]
            busy_cores = int(round(n["cpu"] * nc / 100.0))
            cores = []
            for ci in range(nc):
                if ci < busy_cores:
                    cores.append(int(max(0, min(100, 88 + random.uniform(-12, 12)))))
                else:
                    cores.append(int(max(0, random.uniform(0, 3))))
            n["cores"] = cores
            if n["_down"] > 0:
                n["state"] = "offline"
            elif n["cpu"] > 90:
                n["state"] = "busy"
            else:
                n["state"] = "idle"

    def snapshot(self, sampler):
        nodes = []
        with sampler.lock:
            real = sampler.latest
            real_hist = [round(x.get("cpu_all", 0.0), 1) for x in list(sampler.history)[-20:]]
        for n in self.nodes:
            d = dict((k, v) for k, v in n.items() if not k.startswith("_"))
            d["down"] = n.get("_down", 0)
            nodes.append(d)
        if real:
            nodes.append({
                "name": real.get("host", "localhost") + " (real)", "type": "compute", "real": True,
                "cpu": real.get("cpu_all", 0.0), "sywa": real.get("cpu_sywa", 0.0),
                "mem": real.get("mem_used", 0.0), "swap": real.get("swap_used", 0.0),
                "disk_r": real.get("disk_read", 0.0), "disk_w": real.get("disk_write", 0.0),
                "net_r": real.get("net_recv", 0.0), "net_s": real.get("net_send", 0.0),
                "ib_r": real.get("ib_recv", 0.0), "ib_s": real.get("ib_send", 0.0),
                "mem_r": real.get("mem_read", 0.0), "mem_w": real.get("mem_write", 0.0),
                "gpu": None, "jobs": len(sampler.jobs), "down": 0,
                "ncores": real.get("ncores"),
                "cores": [int(round(c.get("all", 0))) for c in sampler.cores],
                "core_sywa": [round(c.get("sywa", 0), 1) for c in sampler.cores],
                "state": "offline" if time.time() - sampler.last_sample_ts > 10 else
                         ("busy" if real.get("cpu_all", 0) > 90 else "idle"),
                "hist": real_hist,
            })
        return {"ts": time.time(), "cluster": "DEMO-1000", "nodes": nodes}


class PartitionsThread(threading.Thread):
    """聚合端本地定期读取 Slurm 分区信息（节点 -> 分区映射 + 全部区名）。"""

    def __init__(self, part_store):
        threading.Thread.__init__(self, daemon=True)
        self.store = part_store

    def run(self):
        while True:
            try:
                sq = "/opt/slurm/current/bin/sinfo" if os.path.exists("/opt/slurm/current/bin/sinfo") else "sinfo"
                out = _run([sq, "-h", "-N", "-o", "%N %P"], timeout=10)
                nmap = {}
                allp = set()
                for line in out.splitlines():
                    parts = line.split()
                    if len(parts) < 2:
                        continue
                    node = parts[0].split(",")[0]
                    p = parts[1].rstrip("*").strip()
                    if not p:
                        continue
                    allp.add(p)
                    lst = nmap.setdefault(node, [])
                    if p not in lst:
                        lst.append(p)
                for k in nmap:
                    nmap[k].sort()
                with self.store["lock"]:
                    self.store["node_parts"] = nmap
                    self.store["all"] = sorted(allp)
            except Exception:
                pass
            time.sleep(30)


class RealCluster(object):
    """真实节点聚合：从各节点 agent 的 /api/snapshot 拉数据，合成集群快照。"""

    def __init__(self, endpoints, push_store=None, part_store=None):
        # endpoints: [(name, base_url), ...]
        # push_store 不为 None 时：不主动拉取，改为消费各节点 POST 推送的快照
        self.endpoints = endpoints
        self.push_store = push_store
        self.part_store = part_store
        self.nodes = {}
        self.lock = threading.Lock()
        self.cluster_name = "CLUSTER-" + str(len(endpoints)) + "NODES"
        # 立即同步拉一次，避免首帧为空
        self.poll()
        t = threading.Thread(target=self._loop, daemon=True)
        t.start()

    def _loop(self):
        while True:
            time.sleep(1.0)
            try:
                self.poll()
            except Exception:
                pass

    def poll(self):
        results = {}

        if self.push_store is not None:
            with self.push_store["lock"]:
                for name, _ in self.endpoints:
                    results[name] = self.push_store["data"].get(name)
        else:
            def fetch(name, url):
                try:
                    req = urllib.request.Request(url.rstrip("/") + "/api/snapshot")
                    req.add_header("Accept-Encoding", "gzip")
                    with urllib.request.urlopen(req, timeout=2.5) as r:
                        raw = r.read()
                        if r.headers.get("Content-Encoding") == "gzip":
                            raw = gzip.decompress(raw)
                        results[name] = json.loads(raw.decode("utf-8"))
                except Exception:
                    results[name] = None

            ths = []
            for name, url in self.endpoints:
                th = threading.Thread(target=fetch, args=(name, url))
                th.daemon = True
                th.start()
                ths.append(th)
            deadline = time.time() + 3.5
            for th in ths:
                rem = deadline - time.time()
                if rem <= 0:
                    break
                th.join(rem)

        nmap = {}
        if self.part_store is not None:
            with self.part_store["lock"]:
                nmap = dict(self.part_store.get("node_parts") or {})
        with self.lock:
            for name, url in self.endpoints:
                snap = results.get(name)
                prev = self.nodes.get(name)
                if snap and snap.get("latest"):
                    nd = self._to_node(name, url, snap)
                    nd["partitions"] = nmap.get(name, [])
                    # 不在 Slurm 节点表里的：本机聚合端记为 master，其余（登录/存储/管理）记为 service
                    if nmap:
                        if name in nmap:
                            nd["type"] = "compute"
                        elif name == HOST:
                            nd["type"] = "master"
                        else:
                            nd["type"] = "service"
                    self.nodes[name] = nd
                else:
                    if prev is None:
                        prev = {"name": name, "type": "compute", "real": True, "url": url,
                                "ncores": 0, "cores": [], "core_sywa": [],
                                "cpu": 0.0, "sywa": 0.0, "mem": 0.0, "swap": 0.0,
                                "disk_r": 0.0, "disk_w": 0.0, "mem_r": 0.0, "mem_w": 0.0,
                                "net_r": 0.0, "net_s": 0.0, "ib_r": 0.0, "ib_s": 0.0,
                                "gpu": None, "jobs": 0, "hist": [], "down": 0,
                                "partitions": []}
                    prev = dict(prev)
                    prev["state"] = "offline"
                    prev["down"] = int(prev.get("down", 0)) + 1
                    prev["partitions"] = nmap.get(name, prev.get("partitions") or [])
                    if nmap:
                        if name in nmap:
                            prev["type"] = "compute"
                        elif name == HOST:
                            prev["type"] = "master"
                        else:
                            prev["type"] = "service"
                    self.nodes[name] = prev

    @staticmethod
    def _to_node(name, url, snap):
        l = snap.get("latest") or {}
        cores = snap.get("cores") or []
        jobs = snap.get("jobs") or []
        recent = snap.get("recent") or []
        hist = [round(x.get("cpu_all", 0.0), 1) for x in recent[-20:]]
        ts = l.get("ts", 0)
        # 节点间时钟可能不同步：推送模式用服务端接收时间判断新鲜度
        recv_ts = snap.get("_recv_ts")
        age = (time.time() - recv_ts) if recv_ts else (time.time() - ts if ts else 999)
        if age > 10:
            state = "offline"
            down = int(age)
        else:
            state = "busy" if l.get("cpu_all", 0) > 90 else "idle"
            down = 0
        return {
            "name": name, "type": "compute", "real": True, "url": url,
            "cpu": round(l.get("cpu_all", 0.0), 1),
            "sywa": round(l.get("cpu_sywa", 0.0), 1),
            "mem": round(l.get("mem_used", 0.0), 1),
            "swap": round(l.get("swap_used", 0.0), 1),
            "disk_r": round(l.get("disk_read", 0.0), 2),
            "disk_w": round(l.get("disk_write", 0.0), 2),
            "net_r": round(l.get("net_recv", 0.0), 2),
            "net_s": round(l.get("net_send", 0.0), 2),
            "ib_r": round(l.get("ib_recv", 0.0), 2),
            "ib_s": round(l.get("ib_send", 0.0), 2),
            "mem_r": round(l.get("mem_read", 0.0), 1),
            "mem_w": round(l.get("mem_write", 0.0), 1),
            "gpu": None, "jobs": len(jobs),
            "ncores": l.get("ncores", len(cores)),
            "cores": [int(round(c.get("all", 0.0))) for c in cores],
            "core_sywa": [round(c.get("sywa", 0.0), 1) for c in cores],
            "hist": hist, "state": state, "down": down,
            "cpu_model": l.get("cpu_model", ""),
            "mem_total_gb": l.get("mem_total_gb", 0),
            "load1": l.get("load1", 0), "uptime": l.get("uptime", 0),
        }

    def snapshot(self):
        parts = []
        if self.part_store is not None:
            with self.part_store["lock"]:
                parts = list(self.part_store.get("all") or [])
        with self.lock:
            nodes = [self.nodes[n] for n, _ in self.endpoints if n in self.nodes]
        return {"ts": time.time(), "cluster": self.cluster_name, "nodes": nodes, "partitions": parts}


class VMCluster(object):
    """VictoriaMetrics 数据源：聚合端单进程按 PromQL 查询全集群，节点上无需任何 agent。"""

    Q = [
        ("mem", '100*(1 - node_memory_MemAvailable_bytes/node_memory_MemTotal_bytes)'),
        ("memtotal", 'node_memory_MemTotal_bytes'),
        ("swap", '100*(1 - node_memory_SwapFree_bytes/node_memory_SwapTotal_bytes)'),
        ("disk_r", 'sum by(instance)(rate(node_disk_read_bytes_total{device!~"loop.*|dm-.*|md.*|sr.*|ram.*|zram.*|nbd.*"}[1m]))/1048576'),
        ("disk_w", 'sum by(instance)(rate(node_disk_write_bytes_total{device!~"loop.*|dm-.*|md.*|sr.*|ram.*|zram.*|nbd.*"}[1m]))/1048576'),
        ("net_r", 'sum by(instance)(rate(node_network_receive_bytes_total{device!~"lo|veth.*|docker.*|br-.*|virbr.*|cali.*|tunl.*|flannel.*|vxlan.*|cni.*"}[1m]))/1048576'),
        ("net_s", 'sum by(instance)(rate(node_network_transmit_bytes_total{device!~"lo|veth.*|docker.*|br-.*|virbr.*|cali.*|tunl.*|flannel.*|vxlan.*|cni.*"}[1m]))/1048576'),
        ("ib_r", 'sum by(instance)(rate(node_infiniband_port_data_received_bytes_total[1m]))/1048576'),
        ("ib_s", 'sum by(instance)(rate(node_infiniband_port_data_transmitted_bytes_total[1m]))/1048576'),
        ("mem_r", 'sum by(instance)(rate(node_vmstat_pgpgin[1m]))*4/1024'),
        ("mem_w", 'sum by(instance)(rate(node_vmstat_pgpgout[1m]))*4/1024'),
        ("power", 'sum by(instance)(rate(node_rapl_package_joules_total[1m]))'),
        ("temp", 'max by(instance)(node_hwmon_temp_celsius)'),
        ("load1", 'node_load1'),
        ("age", 'time() - timestamp(node_boot_time_seconds)'),
        ("up", 'max by(instance)(up)'),
    ]
    CORE_IDLE = 'rate(node_cpu_seconds_total{mode="idle"}[1m])'
    CORE_SYWA = '(sum by(instance,cpu)(rate(node_cpu_seconds_total{mode="system"}[1m])) + sum by(instance,cpu)(rate(node_cpu_seconds_total{mode="iowait"}[1m])))'

    def __init__(self, endpoints, vm_url, push_store=None, part_store=None):
        self.endpoints = endpoints
        self.vm_url = vm_url.rstrip("/")
        self.push_store = push_store
        self.part_store = part_store
        self.nodes = {}
        self.snaps = {}
        self.recent = {}
        self.jobs_map = {}
        self.jobs_ts = 0.0
        self.lock = threading.Lock()
        self.cluster_name = "CLUSTER-" + str(len(endpoints)) + "NODES"
        self.poll()
        t = threading.Thread(target=self._loop, daemon=True)
        t.start()

    def _loop(self):
        while True:
            time.sleep(2.0)
            try:
                self.poll()
            except Exception:
                pass

    def _query(self, expr, _timeout=8):
        """返回 [(metric_dict, float_value), ...]"""
        try:
            body = urlencode({"query": expr}).encode("utf-8")
            req = urllib.request.Request(self.vm_url + "/api/v1/query", data=body)
            req.add_header("Accept-Encoding", "gzip")
            with urllib.request.urlopen(req, timeout=_timeout) as r:
                raw = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
            data = json.loads(raw.decode("utf-8"))
            out = []
            for item in data.get("data", {}).get("result", []):
                try:
                    v = float(item["value"][1])
                except Exception:
                    continue
                if v != v:  # NaN
                    continue
                out.append((item.get("metric") or {}, v))
            return out
        except Exception:
            return []

    def poll(self):
        res = {}
        ths = []

        def run_q(key, expr):
            res[key] = self._query(expr)

        for key, expr in self.Q:
            t = threading.Thread(target=run_q, args=(key, expr))
            t.daemon = True
            t.start()
            ths.append(t)
        t1 = threading.Thread(target=run_q, args=("core_idle", self.CORE_IDLE))
        t2 = threading.Thread(target=run_q, args=("core_sywa", self.CORE_SYWA))
        t3 = threading.Thread(target=run_q, args=("uname", "node_uname_info"))
        for t in (t1, t2, t3):
            t.daemon = True; t.start()
        ths += [t1, t2, t3]
        for t in ths:
            t.join(timeout=12.0)

        # instance -> nodename 映射（新 node_exporter 的 series 只有 instance 标签，主机名在 node_uname_info.nodename 里）
        inst_map = {}
        for met, _v in res.get("uname") or []:
            inst = met.get("instance")
            nm = met.get("nodename") or met.get("hostname")
            if inst and nm:
                inst_map[inst] = nm

        def host_of(met):
            return inst_map.get(met.get("instance")) or met.get("hostname")

        # 简单指标: node -> value
        simple = {}
        for key, _ in self.Q:
            m = {}
            for met, v in res.get(key) or []:
                h = host_of(met)
                if h:
                    m[h] = v
            simple[key] = m

        # 每核指标: node -> {cpu: value}
        core_idle = {}
        for met, v in res.get("core_idle") or []:
            h = host_of(met); c = met.get("cpu")
            if h is None or c is None:
                continue
            core_idle.setdefault(h, {})[c] = v
        core_sywa = {}
        for met, v in res.get("core_sywa") or []:
            h = host_of(met); c = met.get("cpu")
            if h is None or c is None:
                continue
            core_sywa.setdefault(h, {})[c] = v

        # Slurm 作业（每 3s 一次）
        now = time.time()
        if now - self.jobs_ts >= 3.0:
            try:
                jm = {}
                for j in query_slurm_all_jobs():
                    for h in _expand_nodelist(j.get("nodes", "")):
                        jm.setdefault(h, []).append(j)
                self.jobs_map = jm
            except Exception:
                pass
            self.jobs_ts = now

        nmap = {}
        parts = []
        if self.part_store is not None:
            with self.part_store["lock"]:
                nmap = dict(self.part_store.get("node_parts") or {})
                parts = list(self.part_store.get("all") or [])

        push_data = {}
        if self.push_store is not None:
            with self.push_store["lock"]:
                push_data = dict(self.push_store["data"])

        vm_hosts = set(simple.get("mem") or {}) | set(core_idle)
        new_nodes = {}
        new_snaps = {}
        with self.lock:
            for name, _ in self.endpoints:
                if name in vm_hosts:
                    nd, snap, smp = self._build_vm_node(name, simple, core_idle, core_sywa, nmap, now)
                    if name in self.jobs_map:
                        snap["jobs"] = self.jobs_map[name]
                        nd["jobs"] = len(snap["jobs"])
                    else:
                        snap["jobs"] = []
                        nd["jobs"] = 0
                    dq = self.recent.get(name)
                    if dq is None:
                        dq = deque(maxlen=900)
                        self.recent[name] = dq
                    dq.append(smp)
                    snap["recent"] = list(dq)
                    snap["history_len"] = len(dq)
                    nd["hist"] = [round(x.get("cpu_all", 0.0), 1) for x in list(dq)[-20:]]
                    new_nodes[name] = nd
                    new_snaps[name] = snap
                elif name in push_data:
                    nd = RealCluster._to_node(name, "", push_data[name])
                    nd["type"] = self._node_type(name, nmap)
                    nd["partitions"] = nmap.get(name, [])
                    new_nodes[name] = nd
                else:
                    nd = {"name": name, "type": self._node_type(name, nmap), "real": True, "url": "",
                          "ncores": 0, "cores": [], "core_sywa": [], "cpu": 0.0, "sywa": 0.0,
                          "mem": 0.0, "swap": 0.0, "disk_r": 0.0, "disk_w": 0.0, "mem_r": 0.0,
                          "mem_w": 0.0, "net_r": 0.0, "net_s": 0.0, "ib_r": 0.0, "ib_s": 0.0,
                          "gpu": None, "jobs": 0, "hist": [], "down": 999,
                          "state": "offline", "partitions": nmap.get(name, []),
                          "cpu_model": "", "mem_total_gb": 0, "load1": 0, "uptime": 0}
                    new_nodes[name] = nd
            self.nodes = new_nodes
            self.snaps = new_snaps
        self._last_parts = parts

    def _node_type(self, name, nmap):
        if nmap:
            if name in nmap:
                return "compute"
            if name == HOST:
                return "master"
            return "service"
        return "compute"

    def _build_vm_node(self, name, simple, core_idle, core_sywa, nmap, now):
        def val(key, default=0.0):
            v = (simple.get(key) or {}).get(name)
            return default if v is None else v

        mem = val("mem"); swap = val("swap")
        memtotal = val("memtotal")
        mem_total_gb = round(memtotal / 1073741824.0, 1) if memtotal else 0.0
        mem_used_gb = round(memtotal * mem / 100.0 / 1073741824.0, 1) if memtotal else 0.0
        disk_r = round(val("disk_r"), 2); disk_w = round(val("disk_w"), 2)
        net_r = round(val("net_r"), 2); net_s = round(val("net_s"), 2)
        ib_r = round(val("ib_r"), 2); ib_s = round(val("ib_s"), 2)
        mem_r = round(val("mem_r"), 1); mem_w = round(val("mem_w"), 1)
        pwr_v = (simple.get("power") or {}).get(name)
        power = round(pwr_v, 1) if pwr_v is not None else None
        tmp_v = (simple.get("temp") or {}).get(name)
        temp = round(tmp_v, 1) if tmp_v is not None else None
        load1 = round(val("load1"), 2)
        age = val("age", 999.0)

        cid = core_idle.get(name) or {}
        csy = core_sywa.get(name) or {}
        core_items = []
        for c, idle in cid.items():
            try:
                ci = int(c)
            except Exception:
                continue
            busy = max(0.0, min(100.0, (1.0 - idle) * 100.0))
            sy = max(0.0, min(100.0, csy.get(c, 0.0) * 100.0))
            core_items.append((ci, busy, sy))
        core_items.sort()
        cores = [round(x[1], 1) for x in core_items]           # float 列表，下面也转 int 给 wall
        core_sywa = [round(x[2], 1) for x in core_items]
        ncores = len(core_items)
        if ncores:
            cpu_all = round(sum(cores) / ncores, 1)
            cpu_sywa = round(sum(core_sywa) / ncores, 1)
        else:
            cpu_all = 0.0; cpu_sywa = 0.0

        upv = (simple.get("up") or {}).get(name, 1.0)
        if upv < 1.0 or age > 120.0:
            state = "offline"; down = int(age)
        else:
            state = "busy" if cpu_all > 90 else "idle"; down = 0

        smp = {
            "ts": round(now, 2), "host": name,
            "cpu_all": cpu_all, "cpu_sywa": cpu_sywa,
            "cpu_eff": None, "cpu_peak_gflops": None, "cpu_model": "",
            "ncores": ncores,
            "mem_used": round(mem, 1), "mem_used_gb": mem_used_gb, "mem_total_gb": mem_total_gb,
            "swap_used": round(swap, 1), "swap_total_gb": 0.0,
            "mem_read": mem_r, "mem_write": mem_w,
            "disk_read": disk_r, "disk_write": disk_w, "disk_util": 0.0,
            "nfs_read": 0.0, "nfs_write": 0.0,
            "net_recv": net_r, "net_send": net_s,
            "ib_recv": ib_r, "ib_send": ib_s,
            "power": power, "temp": temp,
            "load1": load1, "load5": load1, "load15": load1, "uptime": 0.0,
        }
        nd = {
            "name": name, "type": self._node_type(name, nmap), "real": True, "url": "",
            "cpu": cpu_all, "sywa": cpu_sywa,
            "mem": round(mem, 1), "swap": round(swap, 1),
            "disk_r": disk_r, "disk_w": disk_w,
            "net_r": net_r, "net_s": net_s, "ib_r": ib_r, "ib_s": ib_s,
            "mem_r": mem_r, "mem_w": mem_w,
            "gpu": None, "jobs": 0,
            "ncores": ncores,
            "cores": [int(round(c)) for c in cores],
            "core_sywa": core_sywa,
            "hist": [], "state": state, "down": down,
            "cpu_model": "", "mem_total_gb": mem_total_gb,
            "load1": load1, "uptime": 0, "partitions": nmap.get(name, []),
        }
        snap = {
            "host": name, "limits": LIMITS, "latest": smp,
            "cores": [{"core": x[0], "all": round(x[1], 1), "sywa": round(x[2], 1), "proc": None}
                      for x in core_items],
            "procs": [], "jobs": [], "recent": [], "history_len": 0,
        }
        return nd, snap, smp

    def snapshot(self):
        parts = getattr(self, "_last_parts", [])
        with self.lock:
            nodes = [self.nodes[n] for n, _ in self.endpoints if n in self.nodes]
        return {"ts": time.time(), "cluster": self.cluster_name, "nodes": nodes, "partitions": parts}

    def snapshot_for(self, name):
        with self.lock:
            snap = self.snaps.get(name)
        if snap is not None:
            return snap
        if self.push_store is not None:
            with self.push_store["lock"]:
                return self.push_store["data"].get(name)
        return None

    def recent_for(self, name):
        snap = self.snapshot_for(name)
        if not snap:
            return None
        return snap.get("recent") or []


class Handler(BaseHTTPRequestHandler):
    sampler = None
    cluster = None
    real_cluster = None
    push_store = None
    vm_cluster = None

    def _query_name(self):
        try:
            qs = parse_qs(urlparse(self.path).query)
            nm = (qs.get("node") or qs.get("name") or [""])[0]
            return nm.strip()
        except Exception:
            return ""

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, body, ctype="application/json"):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, ensure_ascii=False).encode("utf-8")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        if len(body) > 1024 and "gzip" in (self.headers.get("Accept-Encoding") or ""):
            body = gzip.compress(body, 5)
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except BrokenPipeError:
            pass

    def do_GET(self):
        path = self.path.split("?")[0]
        base = os.path.dirname(os.path.abspath(__file__))
        if path in ("/", "/cluster", "/cluster.html"):
            html = _read(os.path.join(base, "cluster.html"), "")
            self._send(200, html, "text/html")
        elif path in ("/node", "/index.html"):
            html = _read(os.path.join(base, "index.html"), "")
            self._send(200, html, "text/html")
        elif path == "/api/cluster":
            if "demo=1" in self.path or self.real_cluster is None:
                self._send(200, self.cluster.snapshot(self.sampler))
            else:
                self._send(200, self.real_cluster.snapshot())
        elif path == "/api/snapshot":
            nm = self._query_name()
            if self.vm_cluster is not None:
                if not nm:
                    nm = HOST
                snap = self.vm_cluster.snapshot_for(nm)
                if snap is None:
                    self._send(404, {"error": "unknown node " + nm})
                else:
                    self._send(200, snap)
            elif nm and self.push_store is not None:
                with self.push_store["lock"]:
                    snap = self.push_store["data"].get(nm)
                if snap is None:
                    self._send(404, {"error": "unknown node " + nm})
                else:
                    self._send(200, snap)
            else:
                self._send(200, self.sampler.snapshot())
        elif path == "/api/history":
            nm = self._query_name()
            if self.vm_cluster is not None:
                if not nm:
                    nm = HOST
                samples = self.vm_cluster.recent_for(nm)
                if samples is None:
                    self._send(404, {"error": "unknown node " + nm})
                else:
                    self._send(200, {"samples": samples, "limits": LIMITS})
            elif nm and self.push_store is not None:
                with self.push_store["lock"]:
                    snap = self.push_store["data"].get(nm)
                if snap is None:
                    self._send(404, {"error": "unknown node " + nm})
                else:
                    self._send(200, {"samples": snap.get("recent") or [], "limits": snap.get("limits") or LIMITS})
            else:
                self._send(200, self.sampler.get_history())
        elif path == "/api/health":
            self._send(200, {"ok": True, "host": HOST})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        path = self.path.split("?")[0]
        if path != "/api/push":
            self._send(404, {"error": "not found"})
            return
        try:
            ln = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(ln) if ln > 0 else b""
            if self.headers.get("Content-Encoding") == "gzip":
                raw = gzip.decompress(raw)
            snap = json.loads(raw.decode("utf-8"))
            nm = snap.get("host") or self.headers.get("X-Openmon-Node") or ""
            nm = nm.strip()
            if not nm or not snap.get("latest"):
                self._send(400, {"error": "bad payload"})
                return
            snap["_recv_ts"] = time.time()
            if self.push_store is not None:
                with self.push_store["lock"]:
                    self.push_store["data"][nm] = snap
            self._send(200, {"ok": True})
        except Exception as e:
            self._send(400, {"error": str(e)})


class PushAgent(threading.Thread):
    """推送模式：每秒把本机快照 gzip 后 POST 到聚合端 /api/push，不监听任何端口。"""

    def __init__(self, sampler, base_url):
        threading.Thread.__init__(self, daemon=True)
        self.sampler = sampler
        self.base_url = base_url.rstrip("/")

    def run(self):
        url = self.base_url + "/api/push"
        while True:
            t0 = time.monotonic()
            try:
                snap = self.sampler.snapshot()
                if snap.get("latest"):
                    body = gzip.compress(json.dumps(snap, ensure_ascii=False).encode("utf-8"), 5)
                    req = urllib.request.Request(url, data=body, method="POST")
                    req.add_header("Content-Type", "application/json")
                    req.add_header("Content-Encoding", "gzip")
                    req.add_header("X-Openmon-Node", HOST)
                    with urllib.request.urlopen(req, timeout=2.0) as r:
                        r.read()
            except Exception:
                pass
            elapsed = time.monotonic() - t0
            time.sleep(max(0.1, INTERVAL - elapsed))


class ThreadingHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def main():
    s = Sampler()
    Handler.sampler = s

    if PUSH_URL:
        # 纯采集端：只推送，不提供 Web 服务
        s.start()
        PushAgent(s, PUSH_URL).start()
        print("openmon push agent on %s -> %s (host=%s)" % (HOST, PUSH_URL, HOST), flush=True)
        while True:
            time.sleep(3600)

    Handler.cluster = DemoCluster()
    push_store = {"lock": threading.Lock(), "data": {}}
    Handler.push_store = push_store
    nodes_env = os.environ.get("PARAMON_NODES", "").strip()
    if nodes_env:
        endpoints = []
        seen = set()
        for item in nodes_env.split(","):
            item = item.strip()
            if not item:
                continue
            if "=" in item:
                nm, u = item.split("=", 1)
            else:
                nm, u = item, ""
            nm = nm.strip()
            if not nm or nm in seen:
                continue
            seen.add(nm)
            endpoints.append((nm, u.strip()))
        part_store = {"lock": threading.Lock(), "node_parts": {}, "all": []}
        PartitionsThread(part_store).start()
        if VM_URL:
            # VictoriaMetrics 数据源模式：节点无需 agent，聚合端只向 VM 查询
            Handler.vm_cluster = VMCluster(endpoints, VM_URL, push_store=push_store, part_store=part_store)
            Handler.real_cluster = Handler.vm_cluster
            print("openmon vm mode, data source: " + VM_URL, flush=True)
        else:
            Handler.real_cluster = RealCluster(endpoints, push_store=push_store, part_store=part_store)
            # 聚合端自身也作为一个节点推送（经本地 HTTP），这样集群墙里能看到管理节点自身
            s.start()
            PushAgent(s, "http://127.0.0.1:%d" % PORT).start()
    else:
        s.start()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print("openmon on http://%s:%d/ (host=%s)" % (socket.gethostbyname(HOST), PORT, HOST), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
