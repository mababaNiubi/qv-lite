"""Render paired comparisons from measured, reopened databases."""
import gzip
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from run_study import BATCHES, HERE, verify_pair

LABELS={"hourly-strict":"小时电表，完整周","hourly-mixed":"小时电表，另一自然周",
        "daily-gaps":"日采气象站，少量缺日","buoy":"浮标，缺报及周期切换",
        "room-jitter":"室内传感器，时钟抖动","parking":"车位状态变化，留出"}
FAMILIES=("four","latest","long")


def load_results(paths):
    groups=defaultdict(dict)
    plans=[]
    for path in paths:
        data=json.loads(gzip.decompress(path.read_bytes()))
        plans.append(data["plan"])
        for r in data["runs"]:
            k=(r["Name"],r["Batch"],r["Round"])
            if r["Variant"] in groups[k]:raise ValueError(f"duplicate {k}")
            groups[k][r["Variant"]]=r
    if plans[0]["engine"]!=plans[1]["engine"] or plans[0]["study_sha256"]!=plans[1]["study_sha256"]:
        raise ValueError("engine or measured code differs between panels")
    out={}
    for n in LABELS:
        out[n]={}
        for b in BATCHES:
            pairs=[]
            for i in range(1,plans[0]["rounds"]+1):
                entries=groups[n,b,i]
                a,c=entries["stock"],entries["step"]
                verify_pair(a,c)
                if [a["Order"],c["Order"]] not in ([0,1],[1,0]):raise ValueError("invalid pair order")
                pairs.append((a,c))
            if sum(p[0]["Order"] for p in pairs)!=len(pairs)//2:
                raise ValueError("unbalanced order")
            out[n][b]=pairs
    if 2*len(groups)!=sum(len(v)*2 for batches in out.values() for v in batches.values()):
        raise ValueError("extra cells")
    return out


def change(pairs,get,lower=False):
    return [100*(1-get(b)/get(a) if lower else get(b)/get(a)-1) for a,b in pairs]


def fmt(pairs,get,digits=1,lower=False):
    a,b=(median(get(p[i]) for p in pairs) for i in range(2))
    delta=100*(1-b/a if lower else b/a-1)
    return f"{a:,.{digits}f} → {b:,.{digits}f} ({delta:+.1f}%)"


def span(vals):
    a,b=min(vals),max(vals)
    return f"{a:,}" if a==b else f"{a:,}–{b:,}"


def rate(r):
    return 1000*r["Rows"]/r["WriteNS"]  # million points/s


def qmetric(cache,family,field):
    def measure(r):
        q=r["Queries"][cache+"/"+family]
        if field=="rate":return 1000*q["Rows"]/q["TotalNS"]
        if field=="wall":return q["TotalNS"]/1e6
        if field=="p99":return q["P99NS"]/1000
        return q[field]
    return measure


def long_write_table(path):
    data=json.loads(gzip.decompress(path.read_bytes()))
    cells=defaultdict(lambda:defaultdict(dict))
    for r in data["runs"]:
        cells[r["Batch"]][r["Round"]][r["Variant"]]=r
    doc=["","## 一季度连续写入复核","",
         "同一张表写入 BDG2 一季度全部 3,177,493 个真实点，再完成最终合并和查询。每档两对，交换运行次序。CPU 秒是 Windows 进程全部线程的用户态与内核态时间之和，覆盖写入阶段及期间刷出和合并。持续写入计时边界与主矩阵相同。","",
         "| 批量 | 持续写入 M点/s | 写入改善率，两对各自结果 | 写入 CPU 秒 | 终态整库 B | 四点 p99 µs | 千序列首次末值合计 ms | 末值 p99 µs | 长查 M点/s |",
         "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for b in BATCHES:
        pairs=[]
        for i in (1,2):
            a,c=cells[b][i]["stock"],cells[b][i]["step"]
            verify_pair(a,c)
            pairs.append((a,c))
        if sum(a["Order"] for a,_ in pairs)!=1:raise ValueError("unbalanced extended write")
        fields=[fmt(pairs,rate,3)," / ".join(f"{v:+.1f}%" for v in change(pairs,rate)),
                fmt(pairs,lambda r:r["WriteCPU"]/1e9,2,True),fmt(pairs,lambda r:r["Disk"]["final"],0,True),
                fmt(pairs,qmetric("default","four","p99"),1,True),fmt(pairs,qmetric("default","latest","wall"),2,True),
                fmt(pairs,qmetric("default","latest","p99"),1,True),fmt(pairs,qmetric("default","long","rate"),3)]
        doc.append("| "+" | ".join([b,*fields])+" |")
    return doc


def render(out):
    doc=["# 常见步长与例外在固定切点下的压实对照","",
         "六组公开实采，各十种写入方式，每格四对，两个执行次序各两次。一季度持续写入复核每格两对。箭头为当前 V2 → 原型，绝对数为各版各轮中位数。括号按两个未取整中位数计算，正数表示改善。吞吐越高越好，耗时、字节和 p99 越低越好。一季度另列每对实际写速变化，可查看波动和反转。","",
         "## 最终文件与时间向量","","文件长度取每版全部 40 次建库的范围。SERIES 和压实清单均计入，WAL 单列。原始时间区是帧解压后、组内去重后的向量字节。每个单元的行组、帧和 QVC 签名在两个版本间一致。","",
         "| 来源 | 序列 / 可见点 | 启用例外的时间向量 / 全部 | 修正间隔数 | 帧 / 行组 | 原始时间区 B | 整库 B | 整库 B/点 | 实际分配 B |",
         "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for n,bs in out.items():
        allpairs=sum(bs.values(),[])
        a,b=allpairs[0]
        field=lambda k: " → ".join(span([p[i]["Disk"][k] for p in allpairs]) for i in range(2))
        vec=b["Layout"]
        doc.append(f"| {LABELS[n]} | {a['Tags']:,} / {a['Rows']:,} | {vec['Vectors'][3]:,} / {sum(vec['Vectors']):,} | {vec['Exceptions']:,} | {vec['Frames']} / {vec['Groups']} | {a['Layout']['TimeBytes']:,} → {vec['TimeBytes']:,} | {field('final')} | {a['Disk']['final']/a['Rows']:.4f} → {b['Disk']['final']/b['Rows']:.4f} | {field('allocated')} |")
    frames=json.loads((HERE/"outer_frames.json").read_bytes())
    doc.extend(["","## 外层压缩复核","",
                "读取 512 点批量第一轮的最终库副本，用生产压缩器分别重放默认档和快速档，逐帧核对原档位得到的长度与文件一致。第三列保留原型的实际帧内容，使用对应基线帧选定的档位。","",
                "| 来源 | 基线帧正文 B | 原型按基线档位 B | 原型实际帧正文 B | 切换档位的帧数 / 总帧数 |",
                "|---|---:|---:|---:|---:|"])
    for n,f in frames.items():
        label=LABELS.get(n,"一季度电表，持续写入复核")
        doc.append(f"| {label} | {f['stock_bytes']:,} | {f['step_at_stock_levels']:,} | {f['step_bytes']:,} | {f['switched_level']} / {f['frames']} |")
    if (HERE/"sustained.json.gz").is_file():
        doc.extend(long_write_table(HERE/"sustained.json.gz"))
    for n,bs in out.items():
        doc.extend(["",f"## {LABELS[n]}","",
            "每轮重新打开各查询场景，帧缓存默认为 4 MiB。四点每轮 256 次。末值按随机顺序每个序列首次查询一次，最多 1,000 条。长查是完整历史，每轮最多 128 条不同序列。末值合计只加 API 调用时间。","",
            "| 批量 | 持续写入 M点/s | 最后强制合并至关闭 ms | 最终整库 B | 四点 p99 µs | 首次末值合计 ms | 末值 p99 µs | 长查 M点/s |",
            "|---|---:|---:|---:|---:|---:|---:|---:|"])
        for b,p in bs.items():
            fields=[fmt(p,rate,3),fmt(p,lambda r:r["FinalNS"]/1e6,1,True),
                    fmt(p,lambda r:r["Disk"]["final"],0,True),
                    fmt(p,qmetric("default","four","p99"),1,True),
                    fmt(p,qmetric("default","latest","wall"),2,True),
                    fmt(p,qmetric("default","latest","p99"),1,True),
                    fmt(p,qmetric("default","long","rate"),3)]
            doc.append("| "+" | ".join([b,*fields])+" |")
        doc.extend(["","关闭数据库帧缓存后，操作系统文件缓存照常工作。","",
            "| 批量 | 四点 p99 µs | 首次末值合计 ms | 末值 p99 µs | 长查 M点/s |",
            "|---|---:|---:|---:|---:|"])
        for b,p in bs.items():
            fields=[fmt(p,qmetric("off",family,field),3 if field=="rate" else 2,field!="rate")
                    for family,field in [("four","p99"),("latest","wall"),("latest","p99"),("long","rate")]]
            doc.append("| "+" | ".join([b,*fields])+" |")
        doc.extend(["","以 512 点批量记录每轮固定查询序列的实际读取。每格为当前 V2 → 原型。","",
            "| 查询 | 请求 / 返回点 | 实读帧 | 文件字节 | 还原帧字节 |",
            "|---|---:|---:|---:|---:|"])
        for cache in ("default","off"):
            for f in FAMILIES:
                p=bs["512"]
                q=p[0][0]["Queries"][cache+"/"+f]
                vals=[fmt(p,qmetric(cache,f,col),0,True) for col in ("Frames","FileBytes","Expanded")]
                doc.append("| "+" | ".join([cache+"/"+f,f"{q['Requests']:,} / {q['Rows']:,}",*vals])+" |")
    return "\n".join(doc)+"\n"


if __name__=="__main__":
    out=load_results([HERE/"measurements.json.gz",HERE/"jitter.json.gz"])
    (HERE/"RESULTS.md").write_text(render(out),encoding="utf-8")
