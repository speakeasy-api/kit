from pathlib import Path
import subprocess as sp, time, statistics, os, re, sys, json, tempfile
variant=sys.argv[1]
root=Path('Cargo.toml'); lock=Path('Cargo.lock')
toml=root.read_text(); locked=lock.read_text()
profile=''
if variant=='core-size': profile='\n[profile.release.package.kit-core]\nopt-level="s"\n'
if variant.startswith('workspace') or variant.startswith('size-no'):
    profile='\n[profile.release]\nopt-level="s"\n'+('lto="off"\n' if variant=='size-no-lto' else '')+'[profile.release.package."*"]\nopt-level=3\n'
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
def runtime(label):
    lib=max(Path('target/release/deps').glob('libkit_core-*.rlib'),key=lambda f:f.stat().st_mtime)
    sp.run(['rustc','--edition','2024','-C','opt-level=3','-L','dependency=target/release/deps','--extern','kit_core='+str(lib),'.github/throughput.rs','-o','/tmp/runtime'],check=True)
    results=sp.check_output(['/tmp/runtime'],text=True).splitlines()[1:]
    print('RUNTIME',label,results,flush=True)
version('0.3.10');measure('cold')
version('0.4.0');measure('workspace');runtime(variant)
