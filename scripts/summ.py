import re,sys,glob,statistics as st
def rng(v): 
    v=sorted(v); return f"{st.median(v):.2f} [{v[0]:.2f}-{v[-1]:.2f}]" if v else "-"
for f in sorted(glob.glob(sys.argv[1])):
    txt=open(f).read()
    lines=re.findall(r"LAB_\w+ .*",txt)
    share=[];drop=[];done=[];arr=[];ex=[];p0=[];ok=0;n=0
    for l in lines:
        n+=1
        m=re.search(r"comp_share=([\d.]+)",l); 
        if m: share.append(float(m[1]))
        m=re.search(r"burst_datagrams=(\d+) burst_dropped~=(\d+)",l)
        if m and int(m[1]): drop.append(100*int(m[2])/int(m[1]))
        m=re.search(r"done_s_p50=([\d.]+)",l)
        if m: done.append(float(m[1]))
        m=re.search(r"arrival_s=([\d.]+)",l)
        if m: arr.append(float(m[1]))
        if "ok=0" in l: ok+=1
        m=re.search(r"fg=\[(\d+), (\d+), (\d+), (\d+), (\d+), (\d+), (\d+), (\d+)\]",l)
        if m: ex.append(int(m[2])+int(m[3])); 
    print(f.replace('.log',''),f"n={n}", "share",rng(share),"drop%",rng(drop),"done",rng(done),"arr",rng(arr),"fail",ok,"excused",ex)
