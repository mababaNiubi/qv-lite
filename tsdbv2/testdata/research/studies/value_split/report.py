"""Render the checked on-disk, query, lifecycle and durable-write measurements."""
import csv
import json
from statistics import median
from build import HERE,BASE
from fields import SPECS
from panels import NAMES
from run import WIDTHS

def records(n):
    with (HERE/n).open(encoding="utf-8-sig",newline="") as f:return list(csv.DictReader(f))
LABEL={"room6":"UCI RH_6","voltage":"UCI 电压","oil":"ETTm2 油温","air":"NOAA 41009 气温","ec2":"NAB EC2 24ae8d",
       "building-all":"同楼温湿度","buoy-bundle":"NOAA 46026 多传感器","all-five":"五个来源合库",
       "sparse":"零星例外","two-rate":"两种采样频率","regime":"工况切换","aligned":"短序列同步例外",
       "independent":"短序列独立例外","ulp-ramp":"缓变 ULP","wide":"随机 IEEE","spill":"大数据区"}
ARMS={"v2":"V2","ordinal":"行号","dual":"双时间轴","cold-ordinal":"合并比较行号","cold-dual":"合并比较双时间轴",
      "budget-ordinal":"有积压时跳过行号候选","budget-dual":"有积压时跳过双时间轴候选"}
def render():
    cells=records("cells.csv");phases=records("stages.csv");tails=records("tails.csv");layout=records("layout.csv")
    meta=json.loads((HERE/"summary.json").read_text());pin=records("windows.csv")
    idx={(x["mode"],x["field"],int(x["batch"]),x["arm"]):x for x in cells}
    ix={(x["mode"],x["field"],x["arm"],x["event"]):x for x in phases if x["batch"]=="512" and x["rep"]=="0"}
    def c(f,p,b=512,mode="capacity"):return idx[mode,f,b,p]
    def num(v):return f"{float(v):,.0f}"
    def pct(v):return f"{float(v):+.1f}%"
    def three(f,k,b=512,mode="capacity",scale=1,places=0):
        return " / ".join(f"{float(c(f,p,b,mode)[k])/scale:,.{places}f}" for p in ("v2","ordinal","dual"))
    def mid(f,arm,k):
        return median(float(c(f,arm,b)[k]) for b in WIDTHS)
    def tab(head):
        return ["","| "+" | ".join(head)+" |","| "+" | ".join(["---"]+["---:"]*(len(head)-1))+" |"]
    def row(*v):return "| "+" | ".join(str(y) for y in v)+" |"
    fields=tuple(SPECS)+tuple(NAMES)
    out=["# 时间与浮点值分流的整库实验","",
         "三种写法共用 V2 的写入队列、WAL、分区容器、按序列归并、帧压缩、持久化和查询。"
         "每次试验创建独立数据库，再重开逐行核对时间戳与 IEEE 位。用于实验的代码只存在于 Git 导出的研究副本。","",
         "## 同样的数据落盘后占多少空间","",
         "以下均为客户端批量 512。三项数值按 V2、公共时间轴加例外行号、双时间轴排列。"
         "逻辑字节含数据、WAL、序列目录和清单。分配字节是对目录内全部文件向 Windows 查询 FileStandardInfo.AllocationSize 后求和。"
         "两者都计入保留文件。卷日志、MFT 和上层目录开销没有归到单库。",
         *tab(("真实数据","行数","关闭后的整库 B","分配 B","文件数","WAL B（V2）"))]
    for f in fields:
        out.append(row(LABEL[f],num(c(f,"v2")["rows"]),three(f,"whole_B"),three(f,"allocated_B"),three(f,"files"),num(c(f,"v2")["wal_B"])))
    out+=["","新读取的五个字段保留原有时间和精度。多传感器回放包括同一栋建筑的温湿度、另一浮标站的多种传感器，以及将五个来源依原时间合入同一个库。"
          "建筑与部分单列来自同一原始数据集，五来源合库复用单列输入。样本来源与摘要见 inputs.json、panel-inputs.json。","",
          "## 实际写入与查询","",
          "写入计时包括 Flush 和 Close。速度变化先对同轮次的策略求比值，再让 12 档批量等权取中位数。"
          "查询绝对值取批量 512 各轮中位数。先测四点随机窗口，再测末值，然后扫描每个序列的全部历史。"
          "高基数输入额外先测 1,000 个不同序列的首次末值。操作系统文件缓存按运行现场保留。",
          *tab(("真实数据","批量 512 写入 M点/s，三组","跨批量写入，行号 / 双时间轴","跨批量 CPU 周期/点，行号 / 双时间轴","各序列全扫合计 ms，三组"))]
    for f in fields:
        out.append(row(LABEL[f],three(f,"pps",scale=1e6,places=3),
                       " / ".join(pct(mid(f,p,"pps_paired_pct")) for p in ("ordinal","dual")),
                       " / ".join(pct(mid(f,p,"cycles_paired_pct")) for p in ("ordinal","dual")),three(f,"scan_ms",places=2)))
    out+=["","四点窗口的 P99 是每轮 256 次请求的分位数，再取各轮中位数。最大值和超过 5 ms 次数覆盖所有轮次。三项数值顺序同上。",
          *tab(("真实多序列库","每侧样本","P99 µs","最慢 ms","超过 5 ms 次数","256 次窗口解开的总帧字节（各轮中位数）"))]
    for f in NAMES:
        z=[next(t for t in tails if (t["mode"],t["field"],t["arm"],t["batch"],t["query"])==("capacity",f,p,"512","Window")) for p in ("v2","ordinal","dual")]
        out.append(row(LABEL[f],z[0]["samples"]," / ".join(f"{float(t['p99_us']):.1f}" for t in z),
                       " / ".join(f"{float(t['max_us'])/1000:.3f}" for t in z)," / ".join(t["over5ms"] for t in z),three(f,"window_expanded_B")))
    out+=["","## 长短序列与四写者","",
          "两路周期信号来自不同的规则采样时钟；另外加入少量偏离刻度、变化工况、共享或打散例外位置的短序列及随机 IEEE 位。"
          "批量 512 的绝对值仍按 V2 / 行号 / 双时间轴排列。",
          *tab(("输入 / 写者","写入 M点/s","关闭分配 B","写入配对变化的跨批量中位数 行号 / 双时间轴"))]
    for mode,s in [("capacity",s) for s in ("two-rate","sparse","regime","aligned","independent","ulp-ramp","wide")]+[("writers4","sparse"),("writers4","independent")]:
        changes=[]
        for arm in ("ordinal","dual"):
            changes.append(median(float(v["pps_paired_pct"]) for v in cells if (v["mode"],v["field"],v["arm"])==(mode,s,arm)))
        out.append(row(LABEL[s]+(" / 四写者" if mode=="writers4" else " / 单写者"),
                       three(s,"pps",mode=mode,scale=1e6,places=3),three(s,"allocated_B",mode=mode)," / ".join(pct(v) for v in changes)))
    out+=["","## 仅在合并中比较完整数据区","",
          "首次刷出沿用普通布局。合并按照同一可见行集、同一个数据区 ID 同时生成两种完整输出。"
          "比较压缩后的所有帧、索引目录、校验和及页头页尾，平手时保留原布局。最终只发布选中的数据区。"
          "两候选均需编码，超过内存暂存上限时会产生真实临时文件。表内每个输入按原始序列分七次 Flush，MaxParts=2。",
          *tab(("输入","V2 关闭 B","合并比较行号 B","合并比较双时间轴 B","选择次数 行号 / 双时间轴","写入变化 行号 / 双时间轴"))]
    for f in fields+("sparse","two-rate","regime","aligned","independent","ulp-ramp"):
        x,y=[c(f,p,mode="merge") for p in ("cold-ordinal","cold-dual")]
        out.append(row(LABEL[f],num(c(f,"v2",mode="merge")["whole_B"]),num(x["whole_B"]),num(y["whole_B"]),
                       " / ".join(f"{float(z['chosen']):.0f}/{float(z['tested']):.0f}" for z in (x,y)),
                       " / ".join(pct(z["pps_paired_pct"]) for z in (x,y))))
    out+=["","## 文件共存、检查点与空间回收","",
          "另用相同的七段写入做文件清点，避免目录遍历混入上面的常规计时。记录 WAL 对查询可见时、提交各步骤、两候选完成、"
          "新数据区已追加而暂存尚未清理、旧文件与合并输出共存、释放快照、关闭后的整个目录。"
          "表内峰值是已观察到的最大分配字节。在线并发及不同文件元数据的读取存在时间差。",
          *tab(("输入 / 策略","WAL 已可见时的最大 WAL B","关闭逻辑 B","关闭分配 B","全程观察到的最大分配 B","观察到的最大临时文件 B"))]
    for f in tuple(NAMES)+("air","spill"):
        for p in ("v2","ordinal","dual","cold-ordinal","cold-dual"):
            a=ix["audit",f,p,"allObserved"];v=ix["audit",f,p,"visible"];final=ix["audit",f,p,"closed"]
            out.append(row(LABEL[f]+" / "+ARMS[p],num(v["max_WAL_B"]),num(final["last_B"]),num(final["last_allocated_B"]),
                           num(a["max_allocated_B"]),num(a["max_temp_B"])))
    out+=["","长读者单独测试。第二次 Flush 后保留快照，直到第七次 Flush 和多次合并均完成再释放。",
          *tab(("输入 / 策略","释放前分配 B","释放后分配 B","回收 B"))]
    for f in ("spill",)+tuple(NAMES):
        for p in ("v2","cold-ordinal","cold-dual"):
            a=ix["pin",f,p,"pinHeld"];b=ix["pin",f,p,"pinReleased"]
            out.append(row(LABEL[f]+" / "+ARMS[p],num(a["last_allocated_B"]),num(b["last_allocated_B"]),
                           num(float(a["last_allocated_B"])-float(b["last_allocated_B"]))))
    out+=["","## 同库持续写入并查询","",
          "每轮在同一个库写入 24,576,000 点，1,000 个序列，目标 45 万点/s，批量 512，短窗口与末值各 120 次/s。"
          "Synced、2 MiB 内存表、MaxParts=4、2 秒事件时间分区。32,000 点预热后开始计时，写入持续约 55 秒，结束时排空、关闭，重开逐点校验。"
          "每经过 2,048,000 点记录一次尚待接入的点、在途与等待刷出的内存表、进程时钟和整个库。"
          "压力策略仅在合并开始时依据是否已有封存表排队决定跳过额外编码。各策略完成两轮。",
          *tab(("策略","持续写入 点/s","CPU 周期/点","进程写出 B/点","关闭分配 B","窗口处最大 WAL B","最大入队待处理点 / 封存表","收尾 ms","比较 / 采用 / 跳过"))]
    for p in ("v2","ordinal","dual","budget-ordinal","budget-dual"):
        z=c("steady",p,mode="soak")
        qs=[q for q in pin if q["mode"]=="soak" and q["arm"]==p]
        out.append(row(ARMS[p],num(z["pps"]),num(z["cycles"]),f"{float(z['write_B_per_point']):.2f}",num(z["allocated_B"]),
                       num(max(float(q["wal_B"]) for q in qs)),f"{max(int(q['Pending']) for q in qs):,} / {max(int(q['Sealed']) for q in qs)}",
                       f"{float(z['drain_ms']):.1f}"," / ".join(f"{float(z[k]):g}" for k in ("tested","chosen","skipped"))))
    out+=["","同样的输入遇到不同的发布和合并进度时，结束文件组成可能不同。两轮关闭后的分配字节及实际跳过次数如下。",
          *tab(("策略","第 1 轮关闭分配 B","第 2 轮关闭分配 B","第 1 / 2 轮跳过次数"))]
    soak_runs={}
    with (HERE/"raw.jsonl").open(encoding="utf-8") as f:
        for line_ in f:
            x=json.loads(line_)
            if x["Mode"]=="soak":soak_runs[x["Arm"],x["Rep"]]=x
    for p in ("v2","ordinal","dual","budget-ordinal","budget-dual"):
        a,b=(soak_runs[p,i] for i in range(2))
        out.append(row(ARMS[p],num(a["Disk"]["Allocated"]),num(b["Disk"]["Allocated"]),f"{a['Choices']['Skipped']} / {b['Choices']['Skipped']}"))
    out+=["","持续读的延迟从计划到达计算，包含排队。每个指标给出 P99、最大值、超过 5 ms 的次数及样本总数。",
          *tab(("策略","四点窗口 P99 / 最大 ms","窗口超 5 ms / 样本","末值 P99 / 最大 ms","末值超 5 ms / 样本"))]
    for p in ("v2","ordinal","dual","budget-ordinal","budget-dual"):
        zs=[next(t for t in tails if (t["mode"],t["arm"],t["query"])==("soak",p,k)) for k in ("LiveWindow","LiveLatest")]
        val=[(f"{float(t['p99_us'])/1000:.2f} / {float(t['max_us'])/1000:.2f}",t["over5ms"]+" / "+t["samples"]) for t in zs]
        out.append(row(ARMS[p],*val[0],*val[1]))
    out+=["","## 实验边界与复跑","",
          "- 分流谓词固定为能按千分之一整数刻度逐位还原的有限 Float64 值，两种布局使用同一判定。混合 run 的常规值用原 FrameTicks，例外连续存八字节 IEEE，外层照常压缩。"
          "单类 run 写普通格式。行号可用间距、位图或等步长表达，比较实际索引长度决定。双时间轴把两路各自的时间向量放入同一个行组时间向量池。",
          "- 每次普通关闭后均核对全库文件长度。查询及合并从实际文件读。实验混合数据区用研究版本 6 标记，普通数据区仍写 5。"
          "基线读端的可读性、版本拒绝、崩溃后重放及过期覆盖见 validation.txt 和 correctness.txt。",
          f"- 主矩阵 {meta['core_trials']:,} 次，多序列真实库 {meta['panel_trials']:,} 次，共重开核对 {meta['scanned_rows']:,} 行（含重复轮次）。"
          "批量 1、16、128、256、512、2,047、2,048、2,049、8,192、65,536、100,000 及循环变长，小输入按实际尾批裁剪。",
          "- 一次 V2 长回放在 240 秒进程时限内未交付完整记录，原样计入 attempts.json。相同二进制和输入重跑，外部监测延长进程观察时间。"
          "这次未完成记录无法划分写入、查询校验或调度的耗时。长回放数值仅统计有完整输出的试次。",
          "- 计入的物理占用是 NTFS 文件默认数据流的分配字节。峰值是观测下界。每个短跑都从空库启动；同库长回放仅覆盖本次机器和负载的约一分钟窗口。"
          "相同输入下的落盘对照可重复，墙钟小样本受 Windows 调度与存储抖动影响。",
          "",f"研究以 Git 对象 {BASE} 为基线。代码和证据使用 [复跑说明](reproduce.md) 及 [原始测量](evidence.zip)。",""]
    (HERE/"README.md").write_text("\n".join(out),encoding="utf-8")
if __name__=="__main__":render()
