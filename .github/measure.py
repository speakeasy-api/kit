from pathlib import Path
import subprocess as sp, time, statistics, os, re, sys, json, tempfile
variant=sys.argv[1]
root=Path('Cargo.toml'); lock=Path('Cargo.lock')
toml=root.read_text(); locked=lock.read_text()
profiles={'baseline':'','no-lto':'lto="off"','incremental':'incremental=true','units':'codegen-units=128','balanced':'codegen-units=128\nopt-level=2'}
profile='\n[profile.release]\n'+profiles[variant]+'\n'
if variant in ('units','balanced'):profile+='[profile.release.package."*"]\ncodegen-units=16\nopt-level=3\n'
def version(v,only=False):
    root.write_text((toml.replace('version.workspace = true',f'version = "{v}"',1) if only else toml.replace('version = "0.3.10"',f'version = "{v}"',1))+profile)
    names='kit' if only else 'kit(?:-core|-fs|-plugins|-tui)?'
    text,n=re.subn(r'(name = "'+names+r'"\nversion = ")0\.3\.10"',lambda m:m[1]+v+'"',locked);assert n==(1 if only else 5);lock.write_text(text)
def measure(case):
    start=time.monotonic();env=dict(os.environ,KIT_RELEASE_BINARY='1');args=['cargo','build','--locked','--release','--bin','kit','--timings','--message-format=json-render-diagnostics'];p=sp.run(args,env=env,stdout=sp.PIPE,text=True,check=True)
    duration=time.monotonic()-start
    records=list(map(json.loads,p.stdout.splitlines()));built=[r['target']['name'] for r in records if r['reason']=='compiler-artifact' and not r['fresh']]
    binary=Path('target/release/kit');v=sp.check_output([binary,'--version'],text=True).strip()
    timings=Path('target/cargo-timings/cargo-timing.html').read_text()
    print('RESULT',case,v,round(duration,2),binary.stat().st_size,len(built),built[-10:],flush=True)
    for line in [l for l in timings.splitlines() if 'kit' in l and '<td' in l][:7]: print('UNIT',line[:140])
    if case=='workspace':
        with tempfile.TemporaryDirectory() as d:
            for sub in [['--help'],['sessions']]:
                times=[]
                for _ in range(31):
                    a=time.monotonic();sp.run([binary,*sub],env=dict(env,HOME=d),stdout=sp.DEVNULL,check=True);times.append(time.monotonic()-a)
                print('LATENCY',sub, round(statistics.median(times)*1000,2),flush=True)
version('0.3.10');measure('cold');measure('unchanged')
if variant=='baseline':version('0.3.11',True);measure('root-only')
version('0.4.0');measure('workspace')
if variant in ('baseline','incremental','balanced'):
    p=Path('crates/kit-core/src/docs.rs');t=p.read_text();p.write_text(t.replace('fn tokenize(', '#[inline(never)]\nfn tokenize(',1));measure('core-change')
