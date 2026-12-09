#!/usr/bin/env python3
"""Read-only Linux host collector; no network, credentials, or raw configs."""
import argparse, datetime, hashlib, json, os, pathlib, platform, re, shutil, subprocess

def run(args):
    if not shutil.which(args[0]): return None
    try:
        p=subprocess.run(args, capture_output=True, text=True, timeout=15, check=False)
        return p.stdout.strip() if p.returncode==0 else None
    except (OSError, subprocess.TimeoutExpired): return None

def read(path):
    try: return pathlib.Path(path).read_text().strip()
    except OSError: return None

def collect(runtime):
    cpu=read('/proc/cpuinfo') or ''
    mem=read('/proc/meminfo') or ''
    model=re.search(r'^model name\s*:\s*(.+)$',cpu,re.M)
    memory=re.search(r'^MemTotal:\s*(\d+) kB',mem,re.M)
    result={'schema_version':1,'collected_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'scope':'current execution environment; not historical benchmark proof','host':{'os':platform.system(),'kernel':platform.release(),'architecture':platform.machine(),'cpu_model':model.group(1) if model else None,'logical_cpus_visible':os.cpu_count(),'affinity_cpu_count':len(os.sched_getaffinity(0)) if hasattr(os,'sched_getaffinity') else None,'memory_bytes_reported':int(memory.group(1))*1024 if memory else None,'cgroup_v2':{k:read('/sys/fs/cgroup/'+k) for k in ['cpu.max','memory.max','cpuset.cpus.effective']}},'block_devices':None,'runtime':{'selected':runtime,'version':None,'containers':[]},'warnings':[]}
    raw=run(['lsblk','-J','-b','-o','TYPE,SIZE,ROTA'])
    if raw:
        try: result['block_devices']=json.loads(raw).get('blockdevices')
        except ValueError: result['warnings'].append('lsblk output could not be parsed')
    if runtime=='docker':
        result['runtime']['version']=run(['docker','version','--format','{{.Server.Version}}'])
        ids=run(['docker','ps','-q'])
        if ids is None: result['warnings'].append('Docker unavailable or inaccessible')
        else:
            for i,cid in enumerate(ids.splitlines(),1):
                # Explicit field selection: never emit Env, labels, mounts, names, or image URLs.
                fmt='{{json .HostConfig.NanoCpus}} {{json .HostConfig.Memory}} {{json .HostConfig.CpuQuota}} {{json .HostConfig.CpuPeriod}} {{json .HostConfig.CpusetCpus}}'
                raw=run(['docker','inspect','--format',fmt,cid])
                if raw is None: result['warnings'].append(f'Container {i} inspection failed'); continue
                try:
                    dec=json.JSONDecoder(); values=[]
                    for _ in range(5):
                        v,end=dec.raw_decode(raw.lstrip()); raw=raw.lstrip()[end:]; values.append(v)
                    result['runtime']['containers'].append(dict(zip(['alias','nano_cpus','memory_limit_bytes','cpu_quota_us','cpu_period_us','cpuset'],[f'container-{i:03d}']+values)))
                except ValueError: result['warnings'].append(f'Container {i} output invalid')
    return result

def main():
    p=argparse.ArgumentParser(); p.add_argument('--runtime',choices=['none','docker'],default='none'); p.add_argument('--out',required=True); a=p.parse_args()
    out=pathlib.Path(a.out); out.mkdir(parents=True,exist_ok=True)
    data=(json.dumps(collect(a.runtime),indent=2)+'\n').encode(); dest=out/'host.json'
    with dest.open('xb') as f: f.write(data)
    (out/'SHA256SUMS').write_text(hashlib.sha256(data).hexdigest()+'  host.json\n')
    print('Created',dest)
if __name__=='__main__': main()
