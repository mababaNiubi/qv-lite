import json,statistics
from pathlib import Path
h=Path(__file__).resolve().parent
def load(p):
    data=json.loads(p.read_bytes())
    x=data["write"]
    assert data["read"]["parts"]==x["parts"]
    assert data["read"]["window"][2]==2048
    return x
def fmt(vals):
    return "| "+" | ".join(str(v) for v in vals)+" |"
lines=["# 复核原表","", "## 千线无节流重放（各版本中位数）","","| 版本 | 轮 | 接收秒 | 至关闭秒 | CPU 秒 | 接收 CPU 秒 | 分配 MiB |","|---|---:|---:|---:|---:|---:|---:|"]
for key in "OCAD":
    xs=[load(p) for p in h.glob("burst*"+key+".json")]
    if xs:
        lines.append(fmt([key,len(xs)]+[round(statistics.median(x[k] for x in xs)/(1048576 if k=="alloc" else 1),4) for k in ["feed","total","cpu","feedCPU","alloc"]]))
lines+=["","## 到达压力","", "5–9 使用高精度时钟。1–4 的应用层短延迟因计时分辨率不足留空。末列为超过 10 ms 周期的组数和最长连续组数。落后取到达至该组接收完成，排干从最后接收至关闭。工作集是整个写进程峰值，分配从写前 GC 后计到关闭。","","| 版本 | 接收秒 | 排干秒 | CPU 秒 | 分配 MiB | 工作集 MiB | 提交/合并 | 写批 P99 ms | 读 P50/P95/P99 ms | 组完成 P99 ms | 末组 ms | 超期/最长 |","|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
def ms(value):
    return round(value/1000,3)
for f in sorted(h.glob("??_*.json"),key=lambda p:p.name[1::-1]):
    x=load(f)
    s=x["stats"]
    n=0
    streak=0
    top=0
    for t in x.get('pulseUS',[]):
        if sum(t[:2])>10000:
            n+=1
            streak+=1
            top=max(top,streak)
        else:
            streak=0
    row=[f"[{f.name[:2]}]({f.name})",round(x["feed"],4),round(x["total"]-x["feed"],4),round(x["cpu"],3),round(x["alloc"]/1048576,1),round(x["peak"]/1048576,1),str(s["Commits"])+"/"+str(s["Merges"])]
    if 'pulseUS' in x:
        row.extend([ms(x["batchUS"][3]),"/".join(str(ms(z)) for z in x["readUS"][1:4]) if x["readUS"] else "—",ms(x['lag'][3]),ms(sum(x['pulseUS'][-1][:2])),f"{n}/{top}"])
    else:
        row.extend(["—"]*5)
    lines.append(fmt(row))
lines+=["","## 单独挂探针的两读者千线复核","","单位为累计毫秒。子项有嵌套，各线程可并行。预留包含等队列，合并入口包括无任务检查，发布等待包含查询与收尾屏障。详见对应 JSON 中 stageMS 数组，依次为调用数、累计、P50、P99、最大值。","","| 样本 | 接入预留 | 写线程处理 | 追加构帧 | 日志追加 | 封表 | 发布等待 | 提交 | 生成分区 | 发布刷出 | 合并 |","|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
for p in sorted(h.glob("stage*.json")):
    st=load(p)['stageMS']
    lines.append(fmt([f"[{p.stem}]({p.name})"]+[round(st[k][1],1) for k in "reserveBatch ingestBlock appendBatch appendWALBlock sealLocked waitIngest commitMemtable encodeMemtable publishFlush mergeOneStep".split()]))
(h/"tables.md").write_text("\n".join(lines)+"\n",encoding="utf8")
