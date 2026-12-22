import re, pathlib
for path in map(pathlib.Path, ['Cargo.toml','Cargo.lock']):
    text=path.read_text()
    if path.name=='Cargo.lock':
        text,n=re.subn(r'(name = "kit(?:-core|-tui|-fs|-plugins)?"\nversion = ")0\.3\.10"',r'\g<1>0.4.0"',text)
        assert n==5,n
    else:
        text=text.replace('version = "0.3.10"','version = "0.4.0"',1)
    path.write_text(text)
