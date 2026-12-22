from build import HERE
from fields import SPECS
from panels import NAMES
from report import LABEL,ARMS,records

def architecture(idx):
    def size(field, arm):
        return f"{float(idx['capacity', field, 512, arm]['allocated']):,.0f}"

    runs = {(row["field"], row["arm"]): row for row in records("layout.csv") if row["mode"] == "capacity"}
    building = runs["building-all", "ordinal"]
    split_clocks = runs["building-all", "dual"]
    buoy = runs["buoy-bundle", "ordinal"]
    return "\n".join([
        "## 架构取舍",
        "",
        "写入优先时，建议沿用当前 V2 的首次刷盘路径。分流适合作为已封存数据区的一种可选表示。"
        "实验沿用同一个分区容器，MANIFEST 发布可见版本，SERIES 保存序列目录，wal/ 保存恢复日志，两路值都写进 data/ 下的同一 QVP。"
        "例如 18 路建筑传感器在批量 512 普通写入并关闭后，三种布局各有 8 个文件。",
        "",
        f"- **共享时间的价值取决于序列之间的对齐。** 建筑多列共写时，公共时间轴加行号的时间向量区共 {int(building['VectorBytes']):,} B，"
        f"两个独立时间轴共 {int(split_clocks['VectorBytes']):,} B。这是外层压缩前的实测。"
        f"相同的行号布局把该库的实际分配从 {size('building-all','v2')} B 降至 {size('building-all','ordinal')} B。",
        f"- **分进例外流的值仍可能很好压缩。** 浮标多列的 {int(buoy['SplitRows']):,} 个混合行中有 {int(buoy['Exceptions']):,} 个例外。"
        f"整库分配为 V2 {size('buoy-bundle','v2')} B、同一时间轴配原始八字节例外 {size('buoy-bundle','ordinal')} B、"
        f"同一时间轴配独立 QVC 例外 {size('buoy-bundle','ordinal-qvc')} B。按现场数据估算收益时，应把例外值、行号、时间向量、索引和外层压缩一起计价。",
        "- **试编码本身要付成本。** 浮标的三次强制合并全部保留 V2，行号候选仍使带合并写入的吞吐下降 27.8%。"
        "大数据区还会同时保留旧文件和未发布的候选。容量预算要覆盖 WAL、两个候选的临时空间、被读快照持有的旧数据，以及新文件发布后的回收时间。",
        "",
        "下一步值得验证的是将可选冷数据重写从刷盘工作线程移出。前台顺序追加 WAL，封存内存表后只编码一次；独立任务在写队列、WAL 回收和剩余空间允许时，"
        "从稳定快照为同一行集生成候选，比较完整压缩数据区。发布前重新确认输入版本及过期边界，旧读者释放后回收原文件。"
        "若候选省不下实际分配单元，可保留现有表示。此独立调度尚待测量，本次验证的是首次刷盘分流和在现有合并线程比较候选两种做法。",
        ""
    ])

def append_results():
    table=records("ablation.csv")
    peaks=records("peak-ranges.csv")
    idx={(x["mode"],x["data"],int(x["batch"]),x["arm"]):x for x in table}
    arms=("v2","ordinal","ordinal-qvc","dual","dual-qvc")
    def line(*xs):return "| "+" | ".join(str(x) for x in xs)+" |"
    def header(*xs):return ["",line(*xs),line("---",*(["---:"]*(len(xs)-1)))]
    out=["## 区分例外值编码和时间布局","",
         "保留相同的分类谓词、时间轴、索引编码、主值编码和外层 Zstd。另一次匹配回放只把例外值从连续八字节 IEEE 改成独立 QVC 列，加四字节流长度。"
         "原型用不同的 run 标记和研究版本 7，保持两种表示可区分。每个真实表在批量 512 运行三组配对，补充试验使用独立二进制和已冻结协议。"
         "下表为包含 WAL 与元数据的关闭总字节。",
         *header("输入","V2","行号＋原始例外","行号＋QVC 例外","双时间轴＋原始例外","双时间轴＋QVC 例外")]
    for f in (*SPECS,*NAMES,"sparse","two-rate","independent"):
        out.append(line(LABEL[f],*(f"{float(idx['capacity',f,512,p]['bytes']):,.0f}" for p in arms)))
    out+=["","同批量下的整库分配字节与实际写入速度如下，速度计至 Flush 和 Close。",
          *header("多序列真实库","V2 分配 B / M点/s","行号原始","行号 QVC","双时间轴原始","双时间轴 QVC")]
    for f in NAMES:
        xs=[idx["capacity",f,512,p] for p in arms]
        out.append(line(LABEL[f],*(f"{float(x['allocated']):,.0f} / {float(x['pps'])/1e6:.3f}" for x in xs)))
    out+=["","## 重复观察物理峰值","",
          "初次清点发现同样的 WAL 长度可能对应不同的分配字节。补充试验用原二进制重复同一提交顺序，以下是三次独立建库时的观测峰值范围。"
          "临时文件列取各轮最大逻辑长度的中位数。",
          *header("输入 / 策略","峰值分配最小 B","峰值分配中位 B","峰值分配最大 B","临时文件中位 B")]
    for s in ("air","building-all","buoy-bundle","spill"):
        for p in ("v2","cold-ordinal","cold-dual"):
            x=next(x for x in peaks if (x["mode"],x["data"],x["arm"])==("audit",s,p))
            out.append(line(LABEL[s]+" / "+ARMS[p],*(f"{float(x[k]):,.0f}" for k in ("peak_alloc_min","peak_alloc_median","peak_alloc_max","temp_median"))))
    out+=["","## 持续写入长尾的第三次配对复核","",
          "前两轮中，同一基线的查询到达延迟跨越了几个数量级。额外五次进程复用原二进制、同一输入、相同的持久化设置与负载。"
          "每组三个数分别是第 1、2、3 轮；最大值和超阈值次数合计全部三轮。服务时间从实际发起 API 调用开始，到达时间从原定发起时刻开始。",
          *header("策略","写入 千点/s","关闭分配 MiB","写者最大落后 ms","末值到达 P99 ms","末值服务 P99 ms","末值最大到达 ms","到达超 5 ms / 样本")]
    soak=records("soak-details.csv")
    for arm in ("v2","ordinal","dual","budget-ordinal","budget-dual"):
        zs=sorted((x for x in soak if x["arm"]==arm),key=lambda v:int(v["rep"]))
        def series(k,scale=1,places=1):
            return " / ".join(f"{float(x[k])/scale:.{places}f}" for x in zs)
        out.append(line(ARMS[arm],series("points_s",1000),series("allocated_B",2**20,2),series("writer_max_lag_ms"),
                        series("LiveLatest_p99_ms",places=2),series("ServiceLatest_p99_ms",places=3),
                        f"{max(float(x['LiveLatest_max_ms']) for x in zs):.2f}",
                        f"{sum(int(x['LiveLatest_over5']) for x in zs):,} / {sum(int(x['LiveLatest_n']) for x in zs):,}"))
    path=HERE/"README.md"
    txt=path.read_text(encoding="utf-8")
    marker="## 实验边界与复跑"
    if txt.count(marker)!=1 or "## 区分例外值编码和时间布局" in txt:raise ValueError("generate the base report first")
    first = "## 同样的数据落盘后占多少空间"
    if txt.count(first) != 1:
        raise ValueError("missing base report introduction")
    txt = txt.replace(first, architecture(idx) + "\n" + first, 1)
    path.write_text(txt.replace(marker,"\n".join(out)+"\n\n"+marker),encoding="utf-8")
if __name__=="__main__":append_results()
