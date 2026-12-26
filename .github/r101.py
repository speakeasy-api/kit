from pathlib import Path
import json,os,subprocess as sp,sys,time
ci=os.environ['MODE']=='ci'
edit=len(sys.argv)>1
win=os.name=='nt'
if edit:
    p=Path('src/main.rs');s=p.read_bytes();needle=b'.version(env!("CARGO_PKG_VERSION"))';assert s.count(needle)==1
    p.write_bytes(s.replace(needle,b'.version(concat!(env!("CARGO_PKG_VERSION"), "-rebuild"))'))
if ci:
    cmd='cargo test --locked -p kit -p kit-fs --test cli --test canonical_paths'.split();folder=Path('target/debug')
else:
    os.environ['KIT_RELEASE_BINARY']='1'
    target='x86_64-pc-windows-msvc' if win else 'x86_64-unknown-linux-gnu'
    cmd='cargo build --locked --release --bin kit --target'.split()+[target];folder=Path('target')/target/'release'
t=time.monotonic(); count=0
with sp.Popen(cmd,stderr=sp.STDOUT,stdout=sp.PIPE,text=True,errors='replace') as proc:
    for line in proc.stdout:
        if 'Compiling ' in line:count+=1
        print(line,end='')
    if proc.wait():sys.exit(proc.returncode)
print('METRIC build_sec', round(time.monotonic()-t,2), 'compiles',count, 'edit',edit)
exe=folder/('kit.exe' if win else 'kit')
version=sp.check_output([exe,'--version'],text=True).strip();print('METRIC version',version);assert version.endswith('-rebuild')==edit
if not ci:
    with sp.Popen([exe,'acp','--protocol-version','1','--credential-store','memory'],stdin=sp.PIPE,stdout=sp.PIPE,text=True) as proc:
        print(json.dumps(dict(id=1,jsonrpc='2.0',method='initialize',params=dict(protocolVersion=1,clientCapabilities={}))),file=proc.stdin,flush=True)
        reply=json.loads(proc.stdout.readline());assert reply['result']['protocolVersion']==1
        proc.stdin.close();assert proc.wait(timeout=20)==0
    print('METRIC ACP ok binary_bytes',exe.stat().st_size)
if not edit:
    sizes={};seen=set()
    for f in Path('target').rglob('*'):
        if f.is_file():
            st=f.stat()
            if st.st_ino and st.st_ino in seen:continue
            seen.add(st.st_ino);sizes[f.suffix]=sizes.get(f.suffix,0)+st.st_size
    print('METRIC target_MiB',round(sum(sizes.values())/2**20),'rlibs',round(sizes.get('.rlib',0)/2**20),'rmeta',round(sizes.get('.rmeta',0)/2**20))
