<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, ref } from 'vue'
import { latestRun } from '../benchHistory'

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
  }>(),
  { lang: 'en' },
)

const isZh = computed(() => props.lang === 'zh')
const allSummary = latestRun.data.summary.all

/* Quick pip install copy pill in Hero */
const pipCopied = ref(false)
let pipTimer: ReturnType<typeof setTimeout> | undefined
async function copyPip() {
  clearTimeout(pipTimer)
  try {
    await navigator.clipboard.writeText('pip install pygoose')
    pipCopied.value = true
    pipTimer = setTimeout(() => { pipCopied.value = false }, 1800)
  } catch {
    pipCopied.value = false
  }
}

/* Band 1: Calm 3-Pillar Architectural Strip */
const heroPillars = computed(() =>
  isZh.value
    ? [
        {
          num: '01',
          title: '进程内、CLI 与 Web Console',
          desc: '嵌入 Python、Rust 或 C11，或用 goose ui 一键打开零外链本地工作台。',
        },
        {
          num: '02',
          title: 'Zero-Catalog Iceberg v3',
          desc: '直接基于 S3 条件写读写 Parquet 与 Iceberg，无需 Hive Metastore 或目录服务。',
        },
        {
          num: '03',
          title: '有界内存与无状态扩展',
          desc: '单机严格内存上限 + 自动 LZ4 落盘，同一条 SQL 无缝扩展到可缩零集群。',
        },
      ]
    : [
        {
          num: '01',
          title: 'In-Process, CLI & Web Console',
          desc: 'Embed in Python, Rust, or C11 — or inspect local Parquet & Iceberg immediately with goose ui.',
        },
        {
          num: '02',
          title: 'Zero-Catalog Iceberg v3',
          desc: 'Read and publish Parquet and Apache Iceberg straight on S3 conditional writes, no metastore needed.',
        },
        {
          num: '03',
          title: 'Bounded Elastic Scale-Out',
          desc: 'Hard memory caps with automatic LZ4 spill on one host; identical SQL across stateless workers.',
        },
      ],
)

/* Band 2: Interactive 3-Topology Architecture Continuum */
type ArchKey = 'local' | 'lakehouse' | 'cluster'
interface ArchTopology {
  key: ArchKey
  num: string
  tabTitle: string
  tabShort: string
  nodes: { k: string; v: string; s: string; core?: boolean }[]
  specs: [string, string][]
  file: string
  code: string
  foot: string
  guideLink: string
  guideLabel: string
}

const archTopologies = computed<ArchTopology[]>(() => [
  {
    key: 'local',
    num: isZh.value ? '拓扑 01' : 'TOPOLOGY 01',
    tabTitle: isZh.value ? '进程内与内置工作台' : 'In-Process & Embedded Console',
    tabShort: isZh.value ? '单机嵌入' : 'In-Process',
    nodes: [
      {
        k: isZh.value ? '客户端' : 'CLIENT',
        v: 'CLI / Python / C11',
        s: isZh.value ? 'Arrow C Stream 零拷贝' : 'Zero-copy Arrow C Stream',
      },
      {
        k: isZh.value ? '引擎' : 'ENGINE',
        v: isZh.value ? 'GooseDB 进程内引擎' : 'GooseDB In-Process',
        s: isZh.value ? 'Rust 向量化 + goose ui' : 'Vectorized Rust + goose ui',
        core: true,
      },
      {
        k: isZh.value ? '开放格式' : 'OPEN DATA',
        v: 'Parquet / Iceberg',
        s: isZh.value ? '本地 NVMe 或 S3 / GCS' : 'Local NVMe or S3 / GCS',
      },
    ],
    specs: [
      [isZh.value ? '部署形态' : 'FOOTPRINT', isZh.value ? '单静态二进制' : '1 static binary'],
      [isZh.value ? '内存上限' : 'MEMORY CAP', '--memory-limit 512M'],
      [isZh.value ? '本地控制台' : 'WORKBENCH', 'goose ui (air-gapped)'],
    ],
    file: 'local_embedded.py',
    code: `import pygoose

# Query local Parquet directly, or launch goose ui ./warehouse
res = pygoose.sql("""
  SELECT o_orderstatus, COUNT(*) AS n
  FROM read_parquet('./orders/*.parquet')
  GROUP BY 1 ORDER BY 1
""")
res.show()`,
    foot: isZh.value ? '零依赖安装 · 与 PyArrow / Polars 零拷贝互通' : 'Zero server setup · PyArrow & Polars zero-copy',
    guideLink: isZh.value ? '/zh/guide/quickstart' : '/guide/quickstart',
    guideLabel: isZh.value ? '快速上手 →' : 'Open Quickstart →',
  },
  {
    key: 'lakehouse',
    num: isZh.value ? '拓扑 02' : 'TOPOLOGY 02',
    tabTitle: isZh.value ? '零目录 Iceberg v3 湖仓' : 'Zero-Catalog Iceberg v3 Lakehouse',
    tabShort: isZh.value ? 'Iceberg 湖仓' : 'Iceberg v3',
    nodes: [
      {
        k: 'OLTP WAL',
        v: 'PostgreSQL + Postberg',
        s: isZh.value ? '亚秒级 Iceberg v3 同步' : 'Sub-second Iceberg v3 DVs',
      },
      {
        k: isZh.value ? '湖仓分析' : 'ANALYTICS',
        v: 'GooseDB + GooseFlow',
        s: isZh.value ? '动态表 + CHECK 质量闸门' : 'Dynamic Tables + CHECK gates',
        core: true,
      },
      {
        k: isZh.value ? '纯对象存储' : 'STORAGE',
        v: 'Pure S3 / MinIO',
        s: isZh.value ? 'S3 条件写 · 零目录服务' : 'S3 conditional writes (0 catalog)',
      },
    ],
    specs: [
      [isZh.value ? '目录服务' : 'CATALOG SERVER', isZh.value ? '无需部署' : 'None required'],
      [isZh.value ? '时间旅行' : 'TIME TRAVEL', 'FOR VERSION AS OF'],
      [isZh.value ? 'CDC 延迟' : 'CDC LATENCY', isZh.value ? '亚秒级落盘' : 'Sub-second flush'],
    ],
    file: 'lakehouse_iceberg.sql',
    code: `-- Zero Hive Metastore, zero Kafka, zero Flink
CREATE TABLE curated.revenue
USING ICEBERG LOCATION 's3://lakehouse/curated'
AS SELECT day, SUM(amount) AS rev
FROM iceberg_scan('s3://lakehouse/orders')
GROUP BY 1;`,
    foot: isZh.value ? '仓库内置 5 分钟 Docker Compose 完整湖仓演示' : '5-minute Docker Compose stack included in repo',
    guideLink: isZh.value ? '/zh/guide/data-sources' : '/guide/data-sources',
    guideLabel: isZh.value ? '数据源与 Iceberg →' : 'Iceberg & Storage →',
  },
  {
    key: 'cluster',
    num: isZh.value ? '拓扑 03' : 'TOPOLOGY 03',
    tabTitle: isZh.value ? '无状态弹性集群（Flock）' : 'Stateless Elastic Flock',
    tabShort: isZh.value ? '弹性集群' : 'Elastic Flock',
    nodes: [
      {
        k: isZh.value ? '调度层' : 'DISPATCH',
        v: isZh.value ? '无外部库协调节点' : 'Stateless Coordinator',
        s: isZh.value ? '零外置元数据库' : 'Zero external metadata DB',
      },
      {
        k: isZh.value ? '执行层' : 'EXECUTION',
        v: isZh.value ? '16 × 弹性 Worker' : '16 × Elastic Workers',
        s: isZh.value ? '直连 TCP + 信用流控' : 'Direct TCP + Credit Flow',
        core: true,
      },
      {
        k: isZh.value ? '冷读实测' : 'RESULT',
        v: '1.03B rows/s Cold S3',
        s: isZh.value ? '约 $0.21 Spot 算力 / TB' : '~$0.21 Spot compute / TB',
      },
    ],
    specs: [
      ['SHUFFLE', 'Direct TCP / S3'],
      [isZh.value ? '弹性伸缩' : 'SCALE-TO-ZERO', isZh.value ? '无状态节点池' : 'Stateless worker pool'],
      [isZh.value ? '客户端改造' : 'CLIENT CHANGE', isZh.value ? 'SQL 零改写' : 'Zero SQL rewrite'],
    ],
    file: 'cluster_flock.sh',
    code: `# Exact same SQL — dispatched to an elastic flock
export GOOSE_ENDPOINT=https://flock.internal:8080
goose sql "CALL tpch(6)"

# Attach stateless workers dynamically
goose worker --join http://coordinator:8080`,
    foot: isZh.value ? '16 × i8g.2xlarge 冷读 S3 1 TB TPC-H 22 题仅 246.0 s' : '246.0 s TPC-H SF1000 across 16 × i8g.2xlarge on cold S3',
    guideLink: isZh.value ? '/zh/guide/local-to-cluster' : '/guide/local-to-cluster',
    guideLabel: isZh.value ? '本地到集群指南 →' : 'Local to Cluster →',
  },
])

const activeArchKey = ref<ArchKey>('local')
const activeArch = computed(
  () => archTopologies.value.find((t) => t.key === activeArchKey.value) ?? archTopologies.value[0],
)
const archCopied = ref(false)
let archTimer: ReturnType<typeof setTimeout> | undefined
async function copyArchCode() {
  clearTimeout(archTimer)
  try {
    await navigator.clipboard.writeText(activeArch.value.code)
    archCopied.value = true
    archTimer = setTimeout(() => { archCopied.value = false }, 1800)
  } catch {
    archCopied.value = false
  }
}

/* Band 3: Unified Interactive Benchmark Observatory */
type BenchScaleKey = 'sf100' | 'sf1000' | 's3_16'
interface BenchBarRow {
  name: string
  gooseText: string
  peerText?: string
  goosePct: number
  peerPct?: number
  tone: 'goose' | 'teal'
}
interface BenchScale {
  key: BenchScaleKey
  label: string
  labelShort: string
  num: string
  badge: string
  copy: string
  facts: [string, string][]
  visTitle: string
  legend: [string, string][]
  rows: BenchBarRow[]
}

const sf100Total = allSummary.goose_total_s.toFixed(1)
const sf100Peer = allSummary.duck_total_s.toFixed(1)
const sf100Pct = Math.max(15, Math.min(95, Math.round((allSummary.goose_total_s / allSummary.duck_total_s) * 100)))
const sf100Geomean = (1 / allSummary.geomean_ratio).toFixed(2)
const sf100Rss = allSummary.rss_geomean_ratio.toFixed(2)

const benchScales = computed<BenchScale[]>(() => [
  {
    key: 'sf100',
    label: isZh.value ? '100 GB · 单机' : '100 GB · Single Node',
    labelShort: isZh.value ? '100G 单机' : '100 GB · 1N',
    num: `${sf100Total} s`,
    badge: isZh.value ? `${allSummary.goose_wins}/${allSummary.count} 胜 · 0 落盘` : `${allSummary.goose_wins}/${allSummary.count} WINS · 0 SPILL`,
    copy: isZh.value
      ? `单机 16 核冷读 100 GB Parquet 全量 121 题（TPC-H + ClickBench + TPC-DS）——几何平均提速 ${sf100Geomean}×，峰值内存仅为基线 ${sf100Rss}×，全程零落盘。`
      : `All ${allSummary.count} cold-cache Parquet queries across TPC-H, ClickBench, and TPC-DS on 16 cores — ${sf100Geomean}× geomean speedup at ${sf100Rss}× peak RSS with zero disk spill.`,
    facts: [
      [isZh.value ? '测试机型' : 'HARDWARE', '1 × i8g.4xlarge (16 vCPU)'],
      [isZh.value ? '内存与落盘' : 'MEMORY', isZh.value ? `${sf100Rss}× 峰值内存 · 0 落盘` : `${sf100Rss}× peak RSS · 0 spill`],
    ],
    visTitle: isZh.value ? '100 GB 冷缓存总耗时与内存对比（越低越好）' : '100 GB COLD-CACHE WALL TIME & RSS (LOWER IS BETTER)',
    legend: [
      ['var(--gl-accent)', 'GooseDB'],
      ['#9DA4B4', isZh.value ? '单机基线' : 'Single-Node Baseline'],
    ],
    rows: [
      {
        name: isZh.value ? '121 题冷读总耗时' : 'All 121 Cold Queries (Total)',
        gooseText: `${sf100Total} s`,
        peerText: `${sf100Peer} s`,
        goosePct: sf100Pct,
        peerPct: 100,
        tone: 'goose',
      },
      {
        name: isZh.value ? '峰值内存占用（几何平均）' : 'Peak Memory Footprint (Geomean)',
        gooseText: `${sf100Rss}×`,
        peerText: '1.00×',
        goosePct: Math.round(allSummary.rss_geomean_ratio * 100),
        peerPct: 100,
        tone: 'teal',
      },
      {
        name: isZh.value ? '硬内存上限压测（512 MiB · 1400 万行 Join）' : 'Hard-Cap Stress (512 MiB · 14M-row Join)',
        gooseText: isZh.value ? '~19 s · 0 OOM' : '~19 s · 0 OOM',
        goosePct: 32,
        tone: 'teal',
      },
    ],
  },
  {
    key: 'sf1000',
    label: isZh.value ? '1 TB · 单机' : '1 TB · Single Node',
    labelShort: isZh.value ? '1TB 单机' : '1 TB · 1N',
    num: '449.8 s',
    badge: isZh.value ? '1.83× 几何平均' : '1.83× GEOMEAN',
    copy: isZh.value
      ? '单台 32 核 NVMe 主机冷读 1 TB 全量 121 题，赢下 117/121 题且峰值内存比基线低 62–71%，TPC-H 22/22 全部无 OOM 跑完。'
      : 'Full 1 TB analytical suite on one 32-core NVMe host — winning 117 of 121 queries while keeping peak memory 62–71% lower than baseline.',
    facts: [
      [isZh.value ? '测试机型' : 'HARDWARE', '1 × i8g.8xlarge (32 vCPU)'],
      [isZh.value ? '峰值内存' : 'PEAK RSS', isZh.value ? '较基线低 62–71%' : '62–71% lower vs baseline'],
    ],
    visTitle: isZh.value ? '1 TB 单机冷读 NVMe 实测（越低越好）' : '1 TB SINGLE-NODE COLD NVME (LOWER IS BETTER)',
    legend: [
      ['var(--gl-accent)', 'GooseDB'],
      ['#9DA4B4', isZh.value ? '单机基线' : 'Single-Node Baseline'],
    ],
    rows: [
      {
        name: isZh.value ? '121 题 1 TB 冷读总耗时' : '121-Query 1 TB Cold Total',
        gooseText: '449.8 s',
        peerText: '823.1 s',
        goosePct: 55,
        peerPct: 100,
        tone: 'goose',
      },
      {
        name: isZh.value ? '峰值内存占用（相对基线）' : 'Peak Memory Footprint (Relative)',
        gooseText: '0.35×',
        peerText: '1.00×',
        goosePct: 35,
        peerPct: 100,
        tone: 'teal',
      },
      {
        name: isZh.value ? '逐行结果校验通过率' : 'Row-for-Row Verification',
        gooseText: '121 / 121 exact',
        goosePct: 100,
        tone: 'teal',
      },
    ],
  },
  {
    key: 's3_16',
    label: isZh.value ? '1 TB · 16 节点冷 S3' : '1 TB · 16-Node Cold S3',
    labelShort: isZh.value ? '1TB 16节点' : '1 TB · 16N S3',
    num: '246.0 s',
    badge: '1.03B ROWS/S',
    copy: isZh.value
      ? '同一条 SQL 无需改写，扩展到 16 台无状态 Spot 节点直读冷 S3 Standard：TPC-H 22 题 4 分 06 秒跑完，0 落盘，总算力成本约 $0.21。'
      : 'The exact same SQL scaled across 16 stateless Spot workers reading 1 TB straight from cold S3 Standard — 4 min 06 s total, zero spill, ~$0.21 compute.',
    facts: [
      [isZh.value ? '集群规模' : 'CLUSTER', '16 × i8g.2xlarge (128 vCPU)'],
      [isZh.value ? '估算算力成本' : 'EST. COMPUTE', isZh.value ? '约 $0.21 AWS Spot · 冷 S3' : '~$0.21 AWS Spot · Cold S3'],
    ],
    visTitle: isZh.value ? '1 TB 冷 S3 16 节点扩展亮点' : '1 TB COLD S3 SCALE-OUT HIGHLIGHTS',
    legend: [
      ['var(--gl-series-2)', isZh.value ? '16 节点弹性集群' : '16-Node Elastic Flock'],
      ['var(--gl-accent)', isZh.value ? '单机 NVMe 参考' : '1-Node NVMe Reference'],
    ],
    rows: [
      {
        name: isZh.value ? 'TPC-H SF1000 全套 22 题' : 'TPC-H SF1000 All 22 Queries',
        gooseText: isZh.value ? '246.0 s（冷 S3）' : '246.0 s (Cold S3)',
        peerText: isZh.value ? '449.8 s（单机 NVMe）' : '449.8 s (1-Node NVMe)',
        goosePct: 55,
        peerPct: 100,
        tone: 'teal',
      },
      {
        name: isZh.value ? 'Q01 全表扫描（60 亿行 lineitem）' : 'Q01 Full Scan (6B lineitem rows)',
        gooseText: '5.85 s · 1.03B rows/s',
        goosePct: 88,
        tone: 'teal',
      },
      {
        name: isZh.value ? '跨阶段直连 Shuffle 与落盘' : 'Inter-Stage Shuffle & Spill',
        gooseText: isZh.value ? 'Direct TCP · 0 落盘' : 'Direct TCP · 0 spill',
        goosePct: 72,
        tone: 'goose',
      },
    ],
  },
])

const activeBenchKey = ref<BenchScaleKey>('sf1000')
const activeBench = computed(
  () => benchScales.value.find((b) => b.key === activeBenchKey.value) ?? benchScales.value[1],
)

/* Band 4: Interactive 5-Layer z-index Execution Crew */
interface FlockMember {
  id: 'w1' | 'w2' | 'chief' | 'w3' | 'w4'
  code: string
  role: string
  metric: string
  desc: string
  src: string
  alt: string
  z: number
  layerClass: string
}

const flockCrew = computed<FlockMember[]>(() => [
  {
    id: 'w1',
    code: 'W-01',
    role: isZh.value ? 'IO 通信工兵' : 'IO Comms',
    metric: 'DIRECT TCP · ARROW IPC',
    desc: isZh.value
      ? '背压流控与零拷贝直连 Shuffle，把节点间数据传输压到极致。'
      : 'Credit-based backpressure and zero-copy Direct TCP / object-store shuffle between stages.',
    src: withBase('/brand/workers/worker-01-comms.webp'),
    alt: 'Worker 01 IO Comms Goose',
    z: 1,
    layerClass: 'flock-layer-w1',
  },
  {
    id: 'w2',
    code: 'W-02',
    role: isZh.value ? '重载扫描工兵' : 'Parquet Scan',
    metric: '1.03B ROWS/S · COLD S3',
    desc: isZh.value
      ? '谓词下推、行组裁剪与并行异步预取，冷读 Parquet 与 Iceberg 不减速。'
      : 'Predicate pushdown, row-group pruning, and parallel async prefetch on cold NVMe & S3.',
    src: withBase('/brand/workers/worker-02-ibeam.webp'),
    alt: 'Worker 02 Heavy Lift Parquet Scan Goose',
    z: 2,
    layerClass: 'flock-layer-w2',
  },
  {
    id: 'chief',
    code: 'COORD',
    role: isZh.value ? '首席系统架构鹅' : 'Chief Systems Goose',
    metric: '121/121 VERIFIED · 0 OOM',
    desc: isZh.value
      ? '统一规划与有界调度，让单机进程与弹性集群跑同一条 SQL 计划。'
      : 'Unified optimizer and bounded scheduler running the exact same SQL locally or across a flock.',
    src: withBase('/brand/mascot-builder-vest.webp'),
    alt: 'Chief Systems Goose with hard hat, reflective vest, coffee and clipboard',
    z: 3,
    layerClass: 'flock-layer-chief',
  },
  {
    id: 'w3',
    code: 'W-03',
    role: isZh.value ? '向量执行工兵' : 'Vector Exec',
    metric: 'SIMD · 1.83× GEOMEAN',
    desc: isZh.value
      ? '面向列存批处理的 Rust SIMD 向量化算子，跑满每一颗 CPU 核心。'
      : 'Columnar vectorized Rust operators tuned to saturate every CPU core and L2/L3 cache line.',
    src: withBase('/brand/workers/worker-03-rack.webp'),
    alt: 'Worker 03 Server Rack Vector Exec Goose',
    z: 2,
    layerClass: 'flock-layer-w3',
  },
  {
    id: 'w4',
    code: 'W-04',
    role: isZh.value ? '内存落盘卫士' : 'Spill Guard',
    metric: 'LZ4 SPILL · HARD CAP',
    desc: isZh.value
      ? '硬性内存上限保护与自动 LZ4 磁盘落盘，512 MiB 下照样稳定跑完千万行 Join。'
      : 'Strict memory cap enforcement with automatic LZ4 grace-hash spill — zero OOM surprises.',
    src: withBase('/brand/workers/worker-04-guard.webp'),
    alt: 'Worker 04 Spill Guard Goose',
    z: 1,
    layerClass: 'flock-layer-w4',
  },
])

const activeWorkerId = ref<FlockMember['id']>('chief')
const activeWorker = computed(
  () => flockCrew.value.find((m) => m.id === activeWorkerId.value) ?? flockCrew.value[2],
)

const streetStickers = computed(() => [
  { id: 'coffee', src: withBase('/brand/stickers/sticker-coffee.webp'), alt: 'Fuelled by Espresso & SQL sticker', tilt: '-3deg' },
  { id: 'flex', src: withBase('/brand/stickers/sticker-flex.webp'), alt: 'Zero OOM Muscle Goose sticker', tilt: '2.5deg' },
  { id: 'shipit', src: withBase('/brand/stickers/sticker-shipit.webp'), alt: 'Ship It Fast sticker', tilt: '-2deg' },
  { id: 'debug', src: withBase('/brand/stickers/sticker-debug.webp'), alt: 'Debug Mode Goose sticker', tilt: '3deg' },
  { id: 'keynote', src: withBase('/brand/stickers/sticker-keynote.webp'), alt: 'Keynote Release Goose sticker', tilt: '-2.5deg' },
  { id: 'emblem', src: withBase('/brand/stickers/sticker-emblem.webp'), alt: 'GeeseLabs Emblem sticker', tilt: '2deg' },
])
</script>

<template>
  <div class="v2-home">
    <!-- Band 1: Iconic Chiaroscuro Angular Chief Systems Goose Hero -->
    <section class="v2-hero" aria-labelledby="home-heading">
      <div class="v2-hero-photo" aria-hidden="true">
        <img
          :src="withBase('/brand/hero-chiaroscuro-light.webp')"
          class="v2-hero-img light-only"
          width="1344"
          height="756"
          alt=""
        />
        <img
          :src="withBase('/brand/hero-chiaroscuro-dark.webp')"
          class="v2-hero-img v2-hero-img-dark dark-only"
          width="1024"
          height="1024"
          alt=""
        />
      </div>

      <div class="v2-hero-stage">
        <div class="v2-hero-copy">
          <span class="v2-kicker">
            <span class="v2-kicker-dot" aria-hidden="true" />
            {{ isZh ? '开源 RUST 分析型 SQL 引擎' : 'OPEN-SOURCE RUST SQL ENGINE' }}
          </span>
          <h1 id="home-heading" class="v2-hero-h1">
            <template v-if="isZh">
              从一只鹅，<br />到一群鹅<span class="v2-accent-dot">。</span>
            </template>
            <template v-else>
              From one goose<br />to a flock<span class="v2-accent-dot">.</span>
            </template>
          </h1>
          <p class="v2-hero-sub">
            {{
              isZh
                ? '在笔记本进程内原地查询 Parquet 与 Apache Iceberg，或把同一条 SQL 无缝分发到无状态弹性集群——有界内存，无需目录服务。'
                : 'Query Parquet and Apache Iceberg in-process on a laptop, or dispatch the exact same SQL across stateless workers — bounded memory, zero catalog server required.'
            }}
          </p>
          <div class="v2-hero-actions">
            <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')" class="btn-goosedb-primary v2-btn-lg">
              {{ isZh ? '快速上手' : 'Get Started' }} <span aria-hidden="true">→</span>
            </a>
            <a
              href="https://github.com/GeeseLabs/GooseDB"
              class="v2-btn-outline"
              target="_blank"
              rel="noopener noreferrer"
            >
              <svg class="v2-gh-icon" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
                <path
                  d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27s1.36.09 2 .27c1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0 0 16 8c0-4.42-3.58-8-8-8Z"
                />
              </svg>
              GitHub <span aria-hidden="true">↗</span>
            </a>
          </div>
          <div class="v2-hero-note">
            <span class="v2-hero-note-label">{{ isZh ? '零依赖 Python 与静态 CLI' : 'Zero-dep Python & static CLI' }}</span>
            <button type="button" class="v2-pip-pill" @click="copyPip" :title="isZh ? '点击复制' : 'Click to copy'">
              <span class="v2-pip-cmd">
                <span class="v2-pip-prompt" aria-hidden="true">$</span>
                <code>pip install pygoose</code>
              </span>
              <span class="v2-pip-state">{{ pipCopied ? (isZh ? '已复制' : 'Copied') : (isZh ? '复制' : 'Copy') }}</span>
            </button>
          </div>
        </div>
      </div>

      <!-- Calm 3-Pillar Architectural Strip -->
      <div class="v2-pillars">
        <div class="v2-pillars-grid">
          <div v-for="item in heroPillars" :key="item.num" class="v2-pillar">
            <div class="v2-pillar-title">
              <span>{{ item.num }}</span>{{ item.title }}
            </div>
            <p class="v2-pillar-desc">{{ item.desc }}</p>
          </div>
        </div>
      </div>
    </section>

    <!-- Band 2: Interactive 3-Topology Architecture Continuum -->
    <section class="v2-band" aria-labelledby="arch-heading">
      <div class="v2-wrap">
        <div class="v2-band-head">
          <div>
            <span class="v2-kicker">{{ isZh ? '01 · 架构演进' : '01 · ARCHITECTURE CONTINUUM' }}</span>
            <h2 id="arch-heading" class="v2-band-h2">
              {{ isZh ? '同一条 SQL 计划，三种运行拓扑。' : 'One SQL plan, three execution topologies.' }}
            </h2>
          </div>
          <a :href="withBase(isZh ? '/zh/architecture/' : '/architecture/')" class="v2-band-link">
            {{ isZh ? '阅读系统架构 →' : 'Architecture & trade-offs →' }}
          </a>
        </div>

        <div class="v2-arch-shell">
          <div class="v2-arch-tabs" role="tablist" :aria-label="isZh ? '运行拓扑' : 'Execution topologies'">
            <button
              v-for="topo in archTopologies"
              :key="topo.key"
              type="button"
              role="tab"
              class="v2-arch-tab"
              :class="{ active: activeArchKey === topo.key }"
              :aria-selected="activeArchKey === topo.key"
              @click="activeArchKey = topo.key; archCopied = false"
            >
              <span class="v2-arch-num">{{ topo.num }}</span>
              <span class="v2-arch-title v2-arch-title-full">{{ topo.tabTitle }}</span>
              <span class="v2-arch-title v2-arch-title-short">{{ topo.tabShort }}</span>
            </button>
          </div>

          <div class="v2-arch-body">
            <div class="v2-arch-diagram">
              <div class="v2-arch-nodes">
                <template v-for="(node, idx) in activeArch.nodes" :key="node.v">
                  <div class="v2-arch-node" :class="{ 'is-core': node.core }">
                    <div class="v2-arch-node-k">{{ node.k }}</div>
                    <div class="v2-arch-node-v">{{ node.v }}</div>
                    <div class="v2-arch-node-s">{{ node.s }}</div>
                  </div>
                  <span v-if="idx < activeArch.nodes.length - 1" class="v2-arch-arrow" aria-hidden="true">→</span>
                </template>
              </div>
              <div class="v2-arch-specs">
                <div v-for="[k, v] in activeArch.specs" :key="k">
                  <div class="v2-arch-spec-k">{{ k }}</div>
                  <div class="v2-arch-spec-v">{{ v }}</div>
                </div>
              </div>
            </div>

            <div class="v2-arch-code">
              <div class="v2-arch-code-head">
                <span class="v2-code-led"><i aria-hidden="true" />{{ activeArch.file }}</span>
                <button type="button" class="v2-code-copy" @click="copyArchCode">
                  {{ archCopied ? (isZh ? '已复制' : 'Copied') : (isZh ? '复制' : 'Copy') }}
                </button>
              </div>
              <pre class="v2-arch-pre"><code>{{ activeArch.code }}</code></pre>
              <div class="v2-arch-code-foot">
                <span>{{ activeArch.foot }}</span>
                <a :href="withBase(activeArch.guideLink)">{{ activeArch.guideLabel }}</a>
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- Band 3: Unified Interactive Benchmark Observatory -->
    <section id="benchmarks" class="v2-band" aria-labelledby="bench-heading">
      <div class="v2-wrap">
        <div class="v2-band-head">
          <div>
            <span class="v2-kicker">{{ isZh ? '02 · 性能基准' : '02 · BENCHMARKS' }}</span>
            <h2 id="bench-heading" class="v2-band-h2">
              {{ isZh ? '单核跑满，扩展诚实。' : 'Fast per core. Honest at scale.' }}
            </h2>
          </div>
          <div class="v2-head-links">
            <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')" class="v2-band-link">
              {{ isZh ? '完整 121 题矩阵 →' : 'Full 121-query matrix →' }}
            </a>
            <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')" class="v2-band-link v2-band-link-muted">
              {{ isZh ? '复现协议 →' : 'Reproduce →' }}
            </a>
          </div>
        </div>

        <div class="v2-bench-obs">
          <div class="v2-bench-bar">
            <div class="v2-bench-tabs" role="tablist" :aria-label="isZh ? '基准尺度' : 'Benchmark scale'">
              <button
                v-for="scale in benchScales"
                :key="scale.key"
                type="button"
                role="tab"
                class="v2-bench-tab"
                :class="{ active: activeBenchKey === scale.key }"
                :aria-selected="activeBenchKey === scale.key"
                @click="activeBenchKey = scale.key"
              >
                <span class="v2-bench-tab-full">{{ scale.label }}</span>
                <span class="v2-bench-tab-short">{{ scale.labelShort }}</span>
              </button>
            </div>
            <span class="v2-bench-method">COLD CACHE · POSIX_FADVISE(DONTNEED) · ROW-VERIFIED</span>
          </div>

          <div class="v2-bench-body">
            <div class="v2-bench-story">
              <div>
                <div class="v2-bench-hero-row">
                  <span class="v2-bench-big">{{ activeBench.num }}</span>
                  <span class="v2-bench-badge">{{ activeBench.badge }}</span>
                </div>
                <p class="v2-bench-copy">{{ activeBench.copy }}</p>
              </div>
              <div class="v2-bench-facts">
                <div v-for="[k, v] in activeBench.facts" :key="k">
                  <div class="v2-bench-fact-k">{{ k }}</div>
                  <div class="v2-bench-fact-v">{{ v }}</div>
                </div>
              </div>
            </div>

            <div class="v2-bench-vis">
              <div class="v2-vis-head">
                <span>{{ activeBench.visTitle }}</span>
                <span class="v2-vis-legend">
                  <span v-for="[color, label] in activeBench.legend" :key="label">
                    <i :style="{ background: color }" aria-hidden="true" />{{ label }}
                  </span>
                </span>
              </div>
              <div v-for="row in activeBench.rows" :key="row.name" class="v2-bv-row">
                <div class="v2-bv-top">
                  <strong>{{ row.name }}</strong>
                  <span>{{ row.gooseText }}<template v-if="row.peerText"> vs {{ row.peerText }}</template></span>
                </div>
                <div class="v2-bv-tracks">
                  <div class="v2-bv-track">
                    <div class="v2-bv-fill" :class="row.tone" :style="{ width: `${row.goosePct}%` }" />
                  </div>
                  <div v-if="row.peerPct" class="v2-bv-track">
                    <div class="v2-bv-fill peer" :style="{ width: `${row.peerPct}%` }" />
                  </div>
                </div>
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- Band 4: Interactive 5-Layer z-index Execution Crew -->
    <section class="v2-band" aria-labelledby="flock-crew-heading">
      <div class="v2-wrap">
        <div class="v2-band-head">
          <div>
            <span class="v2-kicker">
              {{ isZh ? '03 · 施工鹅群 · 5 层独立 WORKER' : '03 · EXECUTION CREW · FROM ONE GOOSE TO A FLOCK' }}
            </span>
            <h2 id="flock-crew-heading" class="v2-band-h2">
              {{ isZh ? '五只工兵鹅，撑起每一段分布式执行。' : 'Five specialists behind every distributed stage.' }}
            </h2>
          </div>
          <span class="v2-wip-pill">
            <span class="v2-wip-led" aria-hidden="true" />
            {{ isZh ? '高速迭代 · 暂勿用于生产' : 'UNDER ULTRA-FAST CONSTRUCTION · NON-PROD' }}
          </span>
        </div>

        <div class="flock-stage-shell">
          <div
            class="flock-stage-canvas"
            role="group"
            :aria-label="isZh ? 'GooseDB 5 层 Worker 鹅群阵容' : 'GooseDB 5-layer Worker Flock'"
          >
            <div class="flock-stage-grid bg-engineering-grid" aria-hidden="true" />
            <button
              v-for="member in flockCrew"
              :key="member.id"
              type="button"
              class="flock-layer"
              :class="[member.layerClass, { 'is-active': activeWorkerId === member.id }]"
              :style="{ '--layer-z': member.z }"
              :aria-pressed="activeWorkerId === member.id"
              @mouseenter="activeWorkerId = member.id"
              @focus="activeWorkerId = member.id"
              @click="activeWorkerId = member.id"
            >
              <img :src="member.src" :alt="member.alt" class="flock-layer-img" decoding="async" />
              <span class="flock-layer-tag">{{ member.code }}</span>
            </button>
          </div>

          <div class="flock-telemetry-bar">
            <div class="flock-telemetry-chips" role="tablist" :aria-label="isZh ? '选择 Worker 节点' : 'Select worker role'">
              <button
                v-for="member in flockCrew"
                :key="`chip-${member.id}`"
                type="button"
                role="tab"
                class="flock-chip"
                :class="{ 'is-active': activeWorkerId === member.id }"
                :aria-selected="activeWorkerId === member.id"
                @click="activeWorkerId = member.id"
              >
                <span class="flock-chip-code">{{ member.code }}</span>
                <span class="flock-chip-role">{{ member.role }}</span>
              </button>
            </div>
            <div class="flock-telemetry-readout">
              <div class="flock-readout-head">
                <span class="flock-readout-led" aria-hidden="true" />
                <strong class="flock-readout-title">{{ activeWorker.code }} · {{ activeWorker.role }}</strong>
                <span class="flock-readout-metric">{{ activeWorker.metric }}</span>
              </div>
              <p class="flock-readout-desc">{{ activeWorker.desc }}</p>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- Band 5: 10% Die-Cut Vinyl Sticker Strip + Architectural Footer -->
    <footer class="v2-footer" :aria-label="isZh ? '站点页脚' : 'Site footer'">
      <div class="v2-wrap">
        <div class="v2-sticker-bar">
          <span class="v2-kicker v2-kicker-muted">
            {{ isZh ? 'GEESELABS 实验室贴纸 · BUILT BY SYSTEMS ENGINEERS' : 'GEESELABS VINYL PACK · BUILT BY SYSTEMS ENGINEERS' }}
          </span>
          <div class="v2-sticker-row">
            <img
              v-for="sticker in streetStickers"
              :key="sticker.id"
              :src="sticker.src"
              :alt="sticker.alt"
              class="v2-vinyl-sticker"
              :style="{ '--tilt': sticker.tilt }"
              decoding="async"
            />
          </div>
        </div>

        <div class="v2-footer-grid">
          <div class="v2-footer-brand">
            <img :src="withBase('/brand/goosedb-lockup-dark.svg')" class="dark-only" height="28" alt="GooseDB by GeeseLabs" />
            <img :src="withBase('/lockup-horizontal.svg')" class="light-only" height="28" alt="GooseDB by GeeseLabs" />
            <p class="v2-footer-tagline">
              {{
                isZh
                  ? '由 GeeseLabs 构建的开源 Rust 分析型 SQL 引擎 · Apache-2.0 许可。'
                  : 'Open-source Rust analytical SQL engine by GeeseLabs · Apache-2.0 licensed.'
              }}
            </p>
            <div class="v2-footer-rss">
              <a :href="withBase(isZh ? '/zh/feed.xml' : '/feed.xml')" class="v2-band-link">RSS</a>
              <span aria-hidden="true">·</span>
              <a :href="withBase('/skill.md')" target="_blank" rel="noopener noreferrer">skill.md</a>
              <span aria-hidden="true">·</span>
              <a :href="withBase('/llms.txt')" target="_blank" rel="noopener noreferrer">llms.txt</a>
            </div>
          </div>

          <div class="v2-footer-col">
            <h4>{{ isZh ? '开发者' : 'DEVELOPERS' }}</h4>
            <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')">{{ isZh ? '快速上手' : 'Quickstart' }}</a>
            <a :href="withBase(isZh ? '/zh/guide/installation' : '/guide/installation')">{{ isZh ? '安装与构建' : 'Installation' }}</a>
            <a :href="withBase(isZh ? '/zh/guide/embed/python' : '/guide/embed/python')">Python (pygoose)</a>
            <a :href="withBase(isZh ? '/zh/guide/local-to-cluster' : '/guide/local-to-cluster')">{{ isZh ? '本地到集群' : 'Local to Cluster' }}</a>
          </div>

          <div class="v2-footer-col">
            <h4>{{ isZh ? '引擎与规范' : 'ENGINE & SPECS' }}</h4>
            <a :href="withBase(isZh ? '/zh/architecture/' : '/architecture/')">{{ isZh ? '系统架构' : 'Architecture' }}</a>
            <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')">{{ isZh ? '性能基准' : 'Benchmarks' }}</a>
            <a :href="withBase(isZh ? '/zh/reference/' : '/reference/')">{{ isZh ? 'SQL 参考手册' : 'SQL Reference' }}</a>
            <a :href="withBase(isZh ? '/zh/reference/stability' : '/reference/stability')">{{ isZh ? 'v1.0 稳定性' : 'v1.0 Stability' }}</a>
          </div>

          <div class="v2-footer-col">
            <h4>{{ isZh ? '社区与项目' : 'PROJECT' }}</h4>
            <a :href="withBase(isZh ? '/zh/blog/' : '/blog/')">{{ isZh ? '技术博客' : 'Engineering Blog' }}</a>
            <a :href="withBase(isZh ? '/zh/contributing/' : '/contributing/')">{{ isZh ? '参与贡献' : 'Contributing' }}</a>
            <a href="https://github.com/GeeseLabs/GooseDB" target="_blank" rel="noopener noreferrer">GitHub ↗</a>
            <a href="https://github.com/GeeseLabs/goose-design" target="_blank" rel="noopener noreferrer">Design System ↗</a>
          </div>
        </div>
      </div>
    </footer>
  </div>
</template>

<style scoped>
.v2-home {
  overflow-x: clip;
  background: var(--bg);
  color: var(--ink);
}

.v2-wrap {
  max-width: 1220px;
  margin: 0 auto;
  padding: 0 clamp(18px, 3.8vw, 36px);
}

.v2-kicker {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-family: var(--font-sans);
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--brand-text);
}

.v2-kicker-muted {
  color: var(--ink-muted);
}

.v2-kicker-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--beak);
  flex-shrink: 0;
}

/* Band 1: Iconic Chiaroscuro Angular Chief Systems Goose Hero */
.v2-hero {
  position: relative;
  border-bottom: 1px solid var(--border);
  background: var(--hero-fade, #F7F7F2);
  overflow: hidden;
}

.v2-hero-photo {
  position: absolute;
  top: 0;
  left: 0;
  right: 0;
  bottom: 88px;
  max-width: 1320px;
  margin: 0 auto;
  z-index: 0;
  pointer-events: none;
  overflow: hidden;
}

.v2-hero-img {
  position: absolute;
  right: clamp(0px, 2.5vw, 36px);
  bottom: 0;
  width: auto;
  height: 100%;
  max-height: 520px;
  max-width: none;
  object-fit: contain;
  object-position: right bottom;
  display: block;
}

.v2-hero-img-dark {
  object-fit: contain;
  object-position: right bottom;
  background: #0C0D0F;
}

.v2-hero-photo::after {
  content: '';
  position: absolute;
  inset: 0;
  background: linear-gradient(
    90deg,
    var(--hero-fade) 0%,
    color-mix(in srgb, var(--hero-fade) 94%, transparent) 40%,
    color-mix(in srgb, var(--hero-fade) 18%, transparent) 56%,
    transparent 68%
  );
}

.v2-hero-stage {
  position: relative;
  z-index: 2;
  max-width: 1220px;
  margin: 0 auto;
  min-height: 510px;
  padding: 0 clamp(18px, 3.8vw, 36px);
  display: grid;
  grid-template-columns: minmax(0, 1.05fr) minmax(0, 0.95fr);
  align-items: center;
}

.v2-hero-copy {
  padding: clamp(44px, 5vw, 64px) 0;
  max-width: 560px;
}

.v2-hero-h1 {
  margin: 16px 0 18px;
  font-family: var(--font-display);
  font-size: clamp(44px, 5.4vw, 70px);
  font-weight: 800;
  line-height: 1.02;
  letter-spacing: -0.042em;
  color: var(--ink);
}

.v2-accent-dot {
  color: var(--beak);
}

.v2-hero-sub {
  margin: 0 0 28px;
  font-size: clamp(16px, 1.35vw, 18px);
  line-height: 1.6;
  color: var(--ink-2);
  max-width: 44ch;
}

.v2-hero-actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 12px;
}

.v2-btn-lg {
  min-height: 44px;
  padding: 10px 20px;
  font-size: 14.5px;
  text-decoration: none;
}

.v2-btn-outline {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  min-height: 44px;
  padding: 10px 18px;
  border-radius: var(--radius-md);
  border: 1px solid var(--border-strong);
  background: var(--surface);
  color: var(--ink);
  font-family: var(--font-sans);
  font-size: 14.5px;
  font-weight: 600;
  text-decoration: none;
  transition: border-color 140ms ease, background-color 140ms ease;
}

.v2-btn-outline:hover {
  border-color: var(--ink);
  background: var(--surface-hover);
}

.v2-gh-icon {
  width: 15px;
  height: 15px;
  flex-shrink: 0;
}

.v2-hero-note {
  margin-top: 20px;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
  font-size: 12.5px;
  color: var(--ink-muted);
}

.v2-pip-pill {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  padding: 5px 11px;
  border-radius: 5px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--ink);
  cursor: pointer;
  transition: border-color 140ms ease;
}

.v2-pip-pill:hover {
  border-color: var(--accent);
}

.v2-pip-cmd {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  min-width: 0;
}

.v2-pip-prompt {
  font-family: var(--font-mono);
  font-size: 12px;
  font-weight: 700;
  color: var(--brand-text);
  user-select: none;
}

.v2-pip-pill code {
  font-family: var(--font-mono);
  font-size: 12px;
  background: transparent;
  padding: 0;
  color: var(--ink);
}

.v2-pip-state {
  font-family: var(--font-sans);
  font-size: 11.5px;
  font-weight: 600;
  color: var(--brand-text);
  flex-shrink: 0;
}

/* Calm 3-Pillar Architectural Strip */
.v2-pillars {
  position: relative;
  z-index: 2;
  border-top: 1px solid var(--border);
  background: var(--surface);
}

.v2-pillars-grid {
  max-width: 1220px;
  margin: 0 auto;
  padding: 0 clamp(18px, 3.8vw, 36px);
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
}

.v2-pillar {
  padding: 20px 24px;
  border-right: 1px solid var(--border);
}

.v2-pillar:first-child { padding-left: 0; }
.v2-pillar:last-child { border-right: 0; padding-right: 0; }

.v2-pillar-title {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13.5px;
  font-weight: 700;
  color: var(--ink);
}

.v2-pillar-title span {
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 600;
  color: var(--brand-text);
}

.v2-pillar-desc {
  margin: 5px 0 0;
  font-size: 12.5px;
  line-height: 1.52;
  color: var(--ink-2);
}

/* Shared Bands */
.v2-band {
  padding: clamp(56px, 6.8vw, 84px) 0;
  border-bottom: 1px solid var(--border);
}

.v2-band-head {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-end;
  justify-content: space-between;
  gap: 14px 20px;
  margin-bottom: 28px;
}

.v2-band-h2 {
  margin: 8px 0 0;
  padding: 0;
  border: 0;
  font-family: var(--font-display);
  font-size: clamp(26px, 3vw, 38px);
  font-weight: 700;
  letter-spacing: -0.034em;
  line-height: 1.12;
  color: var(--ink);
}

.v2-head-links {
  display: inline-flex;
  align-items: center;
  gap: 18px;
}

.v2-band-link {
  font-size: 13.5px;
  font-weight: 600;
  color: var(--brand-text);
  text-decoration: none;
  white-space: nowrap;
}

.v2-band-link:hover {
  text-decoration: underline;
  text-underline-offset: 3px;
}

.v2-band-link-muted {
  color: var(--ink-2);
}

/* Band 2: Architecture Continuum */
.v2-arch-shell {
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  overflow: hidden;
}

.v2-arch-tabs {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  border-bottom: 1px solid var(--border);
  background: var(--surface-subtle);
}

.v2-arch-tab {
  text-align: left;
  padding: 15px 20px;
  border: 0;
  border-right: 1px solid var(--border);
  border-bottom: 2px solid transparent;
  background: transparent;
  color: var(--ink-2);
  cursor: pointer;
  transition: background-color 140ms ease, color 140ms ease, border-color 140ms ease;
}

.v2-arch-tab:last-child { border-right: 0; }
.v2-arch-tab:hover { color: var(--ink); }

.v2-arch-tab.active {
  background: var(--surface);
  color: var(--ink);
  border-bottom-color: var(--beak);
}

.v2-arch-num {
  display: block;
  font-family: var(--font-mono);
  font-size: 10.5px;
  font-weight: 700;
  letter-spacing: 0.05em;
  color: var(--brand-text);
  margin-bottom: 4px;
}

.v2-arch-title {
  display: block;
  font-size: 14px;
  font-weight: 600;
}

.v2-arch-title-short,
.v2-bench-tab-short {
  display: none;
}

.v2-arch-body {
  display: grid;
  grid-template-columns: minmax(0, 1.12fr) minmax(0, 0.88fr);
}

.v2-arch-diagram {
  padding: 28px;
  border-right: 1px solid var(--border);
  background-image:
    linear-gradient(to right, var(--grid-line) 1px, transparent 1px),
    linear-gradient(to bottom, var(--grid-line) 1px, transparent 1px);
  background-size: 28px 28px;
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 22px;
}

.v2-arch-nodes {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
}

.v2-arch-node {
  flex: 1 1 130px;
  padding: 14px;
  border: 1px solid var(--border-strong);
  border-radius: 5px;
  background: var(--surface);
}

.v2-arch-node.is-core {
  border-color: var(--beak);
  background: var(--gl-surface-recess, #14161B);
  color: #F2F3F5;
}

.v2-arch-node-k {
  font-family: var(--font-mono);
  font-size: 10px;
  font-weight: 600;
  letter-spacing: 0.06em;
  color: var(--gl-series-2, #2E7D77);
  text-transform: uppercase;
}

.v2-arch-node-v {
  margin-top: 4px;
  font-size: 13.5px;
  font-weight: 700;
}

.v2-arch-node-s {
  margin-top: 3px;
  font-size: 11.5px;
  color: var(--ink-muted);
}

.v2-arch-node.is-core .v2-arch-node-s {
  color: #9DA4B4;
}

.v2-arch-arrow {
  font-family: var(--font-mono);
  font-weight: 700;
  color: var(--brand-text);
}

.v2-arch-specs {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px;
  padding-top: 16px;
  border-top: 1px solid var(--border);
}

.v2-arch-spec-k {
  font-size: 11px;
  color: var(--ink-muted);
}

.v2-arch-spec-v {
  margin-top: 2px;
  font-family: var(--font-mono);
  font-size: 12px;
  font-weight: 600;
  color: var(--ink);
}

.v2-arch-code {
  background: var(--gl-surface-recess, #14161B);
  color: #E2E6EE;
  padding: 20px 24px;
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 14px;
}

.v2-arch-code-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding-bottom: 10px;
  border-bottom: 1px solid #232732;
}

.v2-code-led {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  font-family: var(--font-mono);
  font-size: 11.5px;
  color: #F2F3F5;
}

.v2-code-led i {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--gl-led-ok, #38D389);
}

.v2-code-copy {
  padding: 3px 9px;
  border-radius: 4px;
  border: 1px solid #303645;
  background: transparent;
  color: #D6DAE3;
  font-family: var(--font-sans);
  font-size: 11.5px;
  font-weight: 500;
  cursor: pointer;
}

.v2-code-copy:hover {
  border-color: #6E7685;
  color: #FFFFFF;
}

.v2-arch-pre {
  margin: 0;
  font-family: var(--font-mono);
  font-size: 12.5px;
  line-height: 1.65;
  color: #D8DCE5;
  overflow-x: auto;
}

.v2-arch-code-foot {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding-top: 12px;
  border-top: 1px solid #232732;
  font-size: 12px;
  color: #8E95A5;
}

.v2-arch-code-foot a {
  color: #E26234;
  font-weight: 600;
  text-decoration: none;
}

/* Band 3: Unified Interactive Benchmark Observatory */
.v2-bench-obs {
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  overflow: hidden;
}

.v2-bench-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 12px 20px;
  border-bottom: 1px solid var(--border);
  background: var(--surface-subtle);
}

.v2-bench-tabs {
  display: inline-flex;
  flex-wrap: wrap;
  gap: 6px;
}

.v2-bench-tab {
  padding: 7px 14px;
  border-radius: 5px;
  border: 1px solid transparent;
  background: transparent;
  color: var(--ink-2);
  font-family: var(--font-sans);
  font-size: 13px;
  font-weight: 600;
  cursor: pointer;
  transition: all 140ms ease;
}

.v2-bench-tab:hover { color: var(--ink); }

.v2-bench-tab.active {
  background: var(--surface);
  border-color: var(--border-strong);
  color: var(--ink);
}

.v2-bench-method {
  font-family: var(--font-mono);
  font-size: 10.5px;
  color: var(--ink-muted);
  letter-spacing: 0.04em;
}

.v2-bench-body {
  display: grid;
  grid-template-columns: minmax(0, 0.92fr) minmax(0, 1.08fr);
}

.v2-bench-story {
  padding: 30px 28px;
  border-right: 1px solid var(--border);
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 24px;
}

.v2-bench-hero-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
}

.v2-bench-big {
  font-family: var(--font-mono);
  font-size: clamp(38px, 4.2vw, 54px);
  font-weight: 700;
  letter-spacing: -0.04em;
  line-height: 1;
  font-variant-numeric: tabular-nums;
  color: var(--ink);
}

.v2-bench-badge {
  padding: 4px 9px;
  border-radius: 4px;
  background: var(--accent-soft);
  color: var(--brand-text);
  font-family: var(--font-mono);
  font-size: 11.5px;
  font-weight: 700;
}

.v2-bench-copy {
  margin: 14px 0 0;
  font-size: 14.5px;
  line-height: 1.65;
  color: var(--ink-2);
  max-width: 44ch;
}

.v2-bench-facts {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 14px;
  padding-top: 18px;
  border-top: 1px solid var(--border);
}

.v2-bench-fact-k {
  font-size: 11px;
  color: var(--ink-muted);
}

.v2-bench-fact-v {
  margin-top: 3px;
  font-family: var(--font-mono);
  font-size: 12.5px;
  font-weight: 600;
  color: var(--ink);
}

.v2-bench-vis {
  padding: 30px 28px;
  display: flex;
  flex-direction: column;
  justify-content: center;
  gap: 20px;
}

.v2-vis-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  font-size: 11.5px;
  font-weight: 600;
  color: var(--ink-muted);
}

.v2-vis-legend {
  display: inline-flex;
  align-items: center;
  gap: 14px;
  color: var(--ink-2);
}

.v2-vis-legend i {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 2px;
  margin-right: 5px;
  vertical-align: -1px;
}

.v2-bv-row {
  display: flex;
  flex-direction: column;
  gap: 7px;
}

.v2-bv-top {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: baseline;
  gap: 8px;
  font-size: 13px;
}

.v2-bv-top strong {
  font-weight: 600;
  color: var(--ink);
}

.v2-bv-top span {
  font-family: var(--font-mono);
  font-size: 12px;
  color: var(--ink-2);
  font-variant-numeric: tabular-nums;
}

.v2-bv-tracks {
  display: flex;
  flex-direction: column;
  gap: 5px;
}

.v2-bv-track {
  height: 10px;
  background: var(--surface-subtle);
  border-radius: 2px;
  overflow: hidden;
}

.v2-bv-fill {
  height: 100%;
  border-radius: 2px;
  transition: width 320ms var(--gl-ease-swiss, cubic-bezier(0.22, 1, 0.36, 1));
}

.v2-bv-fill.goose { background: var(--gl-accent); }
.v2-bv-fill.teal { background: var(--gl-series-2); }
.v2-bv-fill.peer { background: #9DA4B4; opacity: 0.48; }

/* Band 4: Interactive 5-Layer z-index Execution Crew */
.v2-wip-pill {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  padding: 5px 11px;
  border-radius: 4px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--ink-2);
  font-family: var(--font-mono);
  font-size: 10.5px;
  font-weight: 600;
  letter-spacing: 0.05em;
  white-space: nowrap;
}

.v2-wip-led {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--beak);
  box-shadow: 0 0 7px rgba(255, 92, 0, 0.6);
}

.flock-stage-shell {
  position: relative;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  overflow: hidden;
}

.flock-stage-grid {
  position: absolute;
  inset: 0;
  z-index: 0;
  pointer-events: none;
  opacity: 0.72;
}

.flock-stage-canvas {
  position: relative;
  height: 344px;
  width: 100%;
  overflow: hidden;
  border-bottom: 1px solid var(--border);
}

.flock-layer {
  position: absolute;
  bottom: 0;
  left: 50%;
  z-index: var(--layer-z, 1);
  border: 0;
  padding: 0;
  background: transparent;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  align-items: center;
  transition: transform 260ms var(--gl-ease-swiss, cubic-bezier(0.22, 1, 0.36, 1)),
    opacity 220ms ease;
  outline: none;
}

.flock-layer-img {
  display: block;
  width: auto;
  height: var(--layer-h, 280px);
  max-width: none;
  object-fit: contain;
  filter: drop-shadow(0 12px 18px rgba(0, 0, 0, 0.22));
  pointer-events: none;
}

.flock-layer-w1 { --layer-h: 264px; transform: translateX(-224%); }
.flock-layer-w2 { --layer-h: 282px; transform: translateX(-136%); }
.flock-layer-chief { --layer-h: 310px; transform: translateX(-50%); }
.flock-layer-w3 { --layer-h: 282px; transform: translateX(36%); }
.flock-layer-w4 { --layer-h: 264px; transform: translateX(128%); }

.flock-layer:hover,
.flock-layer:focus-visible,
.flock-layer.is-active { z-index: 6; }

.flock-layer-w1.is-active, .flock-layer-w1:hover { transform: translateX(-224%) translateY(-8px) scale(1.03); }
.flock-layer-w2.is-active, .flock-layer-w2:hover { transform: translateX(-136%) translateY(-8px) scale(1.03); }
.flock-layer-chief.is-active, .flock-layer-chief:hover { transform: translateX(-50%) translateY(-8px) scale(1.03); }
.flock-layer-w3.is-active, .flock-layer-w3:hover { transform: translateX(36%) translateY(-8px) scale(1.03); }
.flock-layer-w4.is-active, .flock-layer-w4:hover { transform: translateX(128%) translateY(-8px) scale(1.03); }

.flock-stage-canvas:hover .flock-layer:not(.is-active):not(:hover) {
  opacity: 0.72;
}

.flock-layer-tag {
  position: absolute;
  bottom: 10px;
  padding: 2px 7px;
  border-radius: 3px;
  background: rgba(14, 15, 18, 0.92);
  border: 1px solid rgba(255, 255, 255, 0.16);
  color: #F2F3F5;
  font-family: var(--font-mono);
  font-size: 10px;
  font-weight: 700;
  letter-spacing: 0.06em;
  opacity: 0;
  transform: translateY(4px);
  transition: opacity 180ms ease, transform 180ms ease;
  pointer-events: none;
}

.flock-layer.is-active .flock-layer-tag,
.flock-layer:hover .flock-layer-tag {
  opacity: 1;
  transform: translateY(0);
  border-color: var(--beak);
}

.flock-telemetry-bar {
  display: grid;
  grid-template-columns: minmax(0, 1.15fr) minmax(0, 1fr);
  gap: 16px;
  align-items: center;
  padding: 14px 18px;
  background: var(--gl-surface-recess, #14161B);
  color: #F2F3F5;
}

.flock-telemetry-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.flock-chip {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 6px 10px;
  border-radius: 5px;
  border: 1px solid rgba(255, 255, 255, 0.12);
  background: rgba(255, 255, 255, 0.03);
  color: #A6ADBB;
  font-family: var(--font-sans);
  font-size: 12px;
  font-weight: 500;
  cursor: pointer;
  transition: border-color 140ms ease, background-color 140ms ease, color 140ms ease;
}

.flock-chip:hover {
  border-color: rgba(255, 255, 255, 0.28);
  color: #F2F3F5;
}

.flock-chip.is-active {
  border-color: var(--beak);
  background: rgba(255, 92, 0, 0.14);
  color: #FFFFFF;
}

.flock-chip-code {
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 700;
  color: var(--beak);
}

.flock-telemetry-readout {
  border-left: 1px solid rgba(255, 255, 255, 0.1);
  padding-left: 16px;
}

.flock-readout-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  margin-bottom: 4px;
}

.flock-readout-led {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--gl-led-ok, #38D389);
  box-shadow: 0 0 7px rgba(56, 211, 137, 0.7);
}

.flock-readout-title {
  font-size: 13.5px;
  font-weight: 600;
  color: #FFFFFF;
}

.flock-readout-metric {
  margin-left: auto;
  font-family: var(--font-mono);
  font-size: 10.5px;
  font-weight: 600;
  letter-spacing: 0.05em;
  color: #49A89C;
}

.flock-readout-desc {
  margin: 0;
  font-size: 12.5px;
  line-height: 1.5;
  color: #A6ADBB;
}

/* Band 5: Footer + 10% Sticker Strip */
.v2-footer {
  padding: 40px 0 60px;
}

.v2-sticker-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 14px;
  padding: 14px 20px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface);
  margin-bottom: 36px;
}

.v2-sticker-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: center;
  gap: 14px;
}

.v2-vinyl-sticker {
  height: 54px;
  width: auto;
  object-fit: contain;
  transform: rotate(var(--tilt, 0deg));
  filter: drop-shadow(0 4px 8px rgba(0, 0, 0, 0.16));
  transition: transform 220ms var(--gl-ease-swiss, cubic-bezier(0.22, 1, 0.36, 1));
}

.v2-vinyl-sticker:hover {
  transform: rotate(0deg) translateY(-4px) scale(1.08);
}

.v2-footer-grid {
  display: grid;
  grid-template-columns: 1.45fr repeat(3, minmax(0, 1fr));
  gap: 28px;
}

.v2-footer-brand img {
  height: 28px;
  width: auto;
  display: block;
}

.v2-footer-tagline {
  margin: 12px 0 12px;
  font-size: 13px;
  line-height: 1.6;
  color: var(--ink-muted);
  max-width: 34ch;
}

.v2-footer-rss {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-family: var(--font-mono);
  font-size: 11.5px;
  color: var(--ink-muted);
}

.v2-footer-rss a {
  color: var(--ink-2);
  text-decoration: none;
}

.v2-footer-rss a:hover {
  color: var(--brand-text);
}

.v2-footer-col h4 {
  margin: 0 0 12px;
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--ink-muted);
}

.v2-footer-col a {
  display: block;
  margin-bottom: 8px;
  font-size: 13.5px;
  color: var(--ink-2);
  text-decoration: none;
}

.v2-footer-col a:hover {
  color: var(--ink);
}

/* Responsive */
@media (max-width: 960px) {
  .v2-hero-photo {
    position: relative;
    inset: auto;
    max-width: none;
    margin: 0;
    height: 268px;
    width: 100%;
  }
  .v2-hero-img.light-only {
    left: 50%;
    right: auto;
    top: 0;
    bottom: 0;
    width: auto;
    max-width: none;
    max-height: none;
    height: 100%;
    object-fit: initial;
    transform: translateX(-73%);
  }
  .v2-hero-img-dark {
    left: 0;
    right: 0;
    width: 100%;
    height: 100%;
    max-height: none;
    object-fit: contain;
    object-position: center bottom;
  }
  .v2-hero-photo::after {
    background: linear-gradient(
      0deg,
      var(--hero-fade) 0%,
      color-mix(in srgb, var(--hero-fade) 72%, transparent) 16%,
      transparent 40%
    );
  }
  .v2-hero-stage {
    grid-template-columns: minmax(0, 1fr);
    min-height: 0;
  }
  .v2-hero-copy {
    padding: 16px 0 28px;
    max-width: 100%;
  }
  .v2-pillars-grid,
  .v2-arch-body,
  .v2-bench-body,
  .flock-telemetry-bar {
    grid-template-columns: minmax(0, 1fr);
  }
  .v2-pillar {
    border-right: 0;
    border-bottom: 1px solid var(--border);
    padding: 14px 0;
  }
  .v2-pillar:last-child { border-bottom: 0; }
  .v2-arch-diagram,
  .v2-bench-story {
    border-right: 0;
    border-bottom: 1px solid var(--border);
  }
  .flock-telemetry-readout {
    border-left: 0;
    border-top: 1px solid rgba(255, 255, 255, 0.1);
    padding-left: 0;
    padding-top: 12px;
  }
  .v2-footer-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .v2-footer-brand {
    grid-column: 1 / -1;
    padding-bottom: 18px;
    border-bottom: 1px solid var(--border);
  }
  .flock-stage-canvas { height: 268px; }
  .flock-layer-w1 { --layer-h: 204px; transform: translateX(-196%); }
  .flock-layer-w2 { --layer-h: 220px; transform: translateX(-122%); }
  .flock-layer-chief { --layer-h: 242px; transform: translateX(-50%); }
  .flock-layer-w3 { --layer-h: 220px; transform: translateX(22%); }
  .flock-layer-w4 { --layer-h: 204px; transform: translateX(100%); }
  .flock-layer-w1.is-active, .flock-layer-w1:hover { transform: translateX(-196%) translateY(-6px) scale(1.03); }
  .flock-layer-w2.is-active, .flock-layer-w2:hover { transform: translateX(-122%) translateY(-6px) scale(1.03); }
  .flock-layer-chief.is-active, .flock-layer-chief:hover { transform: translateX(-50%) translateY(-6px) scale(1.03); }
  .flock-layer-w3.is-active, .flock-layer-w3:hover { transform: translateX(22%) translateY(-6px) scale(1.03); }
  .flock-layer-w4.is-active, .flock-layer-w4:hover { transform: translateX(100%) translateY(-6px) scale(1.03); }
}

@media (max-width: 640px) {
  .v2-wrap {
    padding: 0 16px;
  }
  .v2-band {
    padding: 44px 0;
  }
  .v2-band-head {
    gap: 10px;
    margin-bottom: 18px;
  }
  .v2-band-h2 {
    font-size: clamp(23px, 6.6vw, 28px);
    line-height: 1.15;
  }
  .v2-head-links {
    gap: 14px;
  }
  .v2-kicker {
    font-size: 12px;
    letter-spacing: 0.06em;
  }

  /* Mobile Hero: centered chiaroscuro portrait + crisp full-width CTA ergonomics */
  .v2-hero-photo {
    height: 214px;
  }
  .v2-hero-stage {
    padding: 0 16px;
  }
  .v2-hero-copy {
    padding: 6px 0 24px;
  }
  .v2-hero-h1 {
    margin: 10px 0 12px;
    font-size: clamp(36px, 10.2vw, 46px);
    line-height: 1.04;
  }
  .v2-hero-sub {
    margin: 0 0 20px;
    font-size: 15px;
    line-height: 1.56;
  }
  .v2-hero-actions {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 10px;
  }
  .v2-btn-lg,
  .v2-btn-outline {
    width: 100%;
    min-height: 46px;
    justify-content: center;
    padding: 10px 14px;
    font-size: 14.5px;
  }
  .v2-hero-note {
    margin-top: 12px;
    gap: 6px;
    flex-direction: column;
    align-items: stretch;
  }
  .v2-hero-note-label {
    display: none;
  }
  .v2-pip-pill {
    width: 100%;
    min-height: 42px;
    justify-content: space-between;
    padding: 8px 12px;
    border-radius: var(--radius-md);
  }
  .v2-pip-pill code {
    font-size: 12.5px;
  }
  .v2-pip-state {
    font-size: 12px;
    padding: 2px 8px;
    border-radius: 4px;
    background: var(--accent-soft);
  }
  .v2-pillars-grid {
    padding: 0 16px;
  }
  .v2-pillar {
    padding: 14px 0;
  }
  .v2-pillar-title {
    font-size: 14px;
  }
  .v2-pillar-title span {
    font-size: 12px;
  }
  .v2-pillar-desc {
    font-size: 13px;
  }

  /* Band 2: 1-row 3-segment tabs + vertical pipeline flow + key-value specs */
  .v2-arch-tabs {
    grid-template-columns: repeat(3, minmax(0, 1fr));
  }
  .v2-arch-tab {
    padding: 10px 8px;
    text-align: center;
    border-right: 1px solid var(--border);
    border-bottom: 2px solid transparent;
    min-height: 52px;
    display: flex;
    flex-direction: column;
    justify-content: center;
    align-items: center;
  }
  .v2-arch-tab:last-child {
    border-right: 0;
  }
  .v2-arch-num {
    font-size: 10px;
    margin-bottom: 2px;
  }
  .v2-arch-title-full {
    display: none;
  }
  .v2-arch-title-short {
    display: block;
    font-size: 12.5px;
    line-height: 1.2;
  }
  .v2-arch-diagram {
    padding: 16px;
    gap: 14px;
  }
  .v2-arch-nodes {
    flex-direction: column;
    align-items: stretch;
    gap: 4px;
  }
  .v2-arch-node {
    flex: none;
    width: 100%;
    padding: 12px 14px;
  }
  .v2-arch-node-k {
    font-size: 11px;
  }
  .v2-arch-node-v {
    font-size: 14px;
  }
  .v2-arch-node-s {
    font-size: 12px;
  }
  .v2-arch-arrow {
    display: flex;
    align-items: center;
    justify-content: center;
    height: 18px;
    font-size: 14px;
    transform: rotate(90deg);
  }
  .v2-arch-specs {
    grid-template-columns: minmax(0, 1fr);
    gap: 0;
    padding-top: 8px;
  }
  .v2-arch-specs > div {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 12px;
    padding: 7px 0;
    border-bottom: 1px dashed var(--border);
  }
  .v2-arch-specs > div:last-child {
    border-bottom: 0;
    padding-bottom: 0;
  }
  .v2-arch-spec-k {
    font-size: 11.5px;
    flex-shrink: 0;
  }
  .v2-arch-spec-v {
    margin-top: 0;
    font-size: 12px;
    text-align: right;
  }
  .v2-arch-code {
    padding: 16px;
    gap: 12px;
  }
  .v2-code-copy {
    min-height: 30px;
    padding: 4px 10px;
    font-size: 12px;
  }
  .v2-arch-pre {
    font-size: 12px;
    line-height: 1.6;
  }
  .v2-arch-code-foot {
    flex-direction: column;
    align-items: flex-start;
    gap: 6px;
  }

  /* Band 3: 1-row 3-column benchmark scale tabs + readable facts */
  .v2-bench-bar {
    padding: 10px 12px;
    gap: 8px;
    flex-direction: column;
    align-items: stretch;
  }
  .v2-bench-tabs {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 4px;
    width: 100%;
  }
  .v2-bench-tab {
    padding: 8px 4px;
    font-size: 12px;
    text-align: center;
    min-height: 36px;
    white-space: nowrap;
  }
  .v2-bench-tab-full {
    display: none;
  }
  .v2-bench-tab-short {
    display: inline;
  }
  .v2-bench-method {
    font-size: 10.5px;
    text-align: center;
    line-height: 1.35;
  }
  .v2-bench-story {
    padding: 20px 16px;
    gap: 16px;
  }
  .v2-bench-big {
    font-size: 38px;
  }
  .v2-bench-copy {
    font-size: 14px;
    margin-top: 10px;
  }
  .v2-bench-facts {
    grid-template-columns: minmax(0, 1fr);
    gap: 0;
    padding-top: 10px;
  }
  .v2-bench-facts > div {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 12px;
    padding: 7px 0;
    border-bottom: 1px dashed var(--border);
  }
  .v2-bench-facts > div:last-child {
    border-bottom: 0;
    padding-bottom: 0;
  }
  .v2-bench-fact-k {
    font-size: 11.5px;
    flex-shrink: 0;
  }
  .v2-bench-fact-v {
    margin-top: 0;
    font-size: 12px;
    text-align: right;
  }
  .v2-bench-vis {
    padding: 18px 16px 20px;
    gap: 16px;
  }
  .v2-vis-head {
    font-size: 12px;
  }
  .v2-bv-top {
    font-size: 13px;
    gap: 4px 8px;
  }

  /* Band 4: Execution Crew — zero overlap, swipeable dark telemetry chips */
  .v2-wip-pill {
    font-size: 11px;
    white-space: normal;
    line-height: 1.35;
  }
  .flock-stage-canvas {
    height: 206px;
  }
  .flock-layer-w1 { --layer-h: 146px; transform: translateX(-166%); }
  .flock-layer-w2 { --layer-h: 160px; transform: translateX(-106%); }
  .flock-layer-chief { --layer-h: 180px; transform: translateX(-50%); }
  .flock-layer-w3 { --layer-h: 160px; transform: translateX(6%); }
  .flock-layer-w4 { --layer-h: 146px; transform: translateX(68%); }
  .flock-layer-w1.is-active, .flock-layer-w1:hover { transform: translateX(-166%) translateY(-5px) scale(1.03); }
  .flock-layer-w2.is-active, .flock-layer-w2:hover { transform: translateX(-106%) translateY(-5px) scale(1.03); }
  .flock-layer-chief.is-active, .flock-layer-chief:hover { transform: translateX(-50%) translateY(-5px) scale(1.03); }
  .flock-layer-w3.is-active, .flock-layer-w3:hover { transform: translateX(6%) translateY(-5px) scale(1.03); }
  .flock-layer-w4.is-active, .flock-layer-w4:hover { transform: translateX(68%) translateY(-5px) scale(1.03); }
  .flock-telemetry-bar {
    padding: 14px;
    gap: 12px;
  }
  .flock-telemetry-chips {
    flex-wrap: nowrap;
    overflow-x: auto;
    -webkit-overflow-scrolling: touch;
    scrollbar-width: none;
    gap: 8px;
    padding-bottom: 2px;
  }
  .flock-telemetry-chips::-webkit-scrollbar {
    display: none;
  }
  .flock-chip {
    flex-shrink: 0;
    min-height: 36px;
    padding: 6px 11px;
    font-size: 12.5px;
    white-space: nowrap;
  }
  .flock-chip-code {
    font-size: 11.5px;
  }
  .flock-readout-head {
    gap: 6px 8px;
  }
  .flock-readout-metric {
    margin-left: 0;
    width: 100%;
    padding-left: 14px;
    font-size: 11.5px;
  }
  .flock-readout-desc {
    font-size: 13px;
  }

  /* Band 5: Sticker strip + compact 2-column footer */
  .v2-footer {
    padding: 32px 0 44px;
  }
  .v2-sticker-bar {
    padding: 14px 16px;
    justify-content: center;
    text-align: center;
    margin-bottom: 28px;
    gap: 12px;
  }
  .v2-sticker-row {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    justify-items: center;
    gap: 12px 16px;
    width: 100%;
  }
  .v2-vinyl-sticker {
    height: 46px;
  }
  .v2-footer-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 20px 16px;
  }
  .v2-footer-col a {
    padding: 4px 0;
    margin-bottom: 2px;
    font-size: 14px;
  }
}

@media (max-width: 385px) {
  .flock-layer-w1 { --layer-h: 138px; transform: translateX(-158%); }
  .flock-layer-w2 { --layer-h: 152px; transform: translateX(-102%); }
  .flock-layer-chief { --layer-h: 172px; transform: translateX(-50%); }
  .flock-layer-w3 { --layer-h: 152px; transform: translateX(2%); }
  .flock-layer-w4 { --layer-h: 138px; transform: translateX(62%); }
  .flock-layer-w1.is-active, .flock-layer-w1:hover { transform: translateX(-158%) translateY(-5px) scale(1.03); }
  .flock-layer-w2.is-active, .flock-layer-w2:hover { transform: translateX(-102%) translateY(-5px) scale(1.03); }
  .flock-layer-chief.is-active, .flock-layer-chief:hover { transform: translateX(-50%) translateY(-5px) scale(1.03); }
  .flock-layer-w3.is-active, .flock-layer-w3:hover { transform: translateX(2%) translateY(-5px) scale(1.03); }
  .flock-layer-w4.is-active, .flock-layer-w4:hover { transform: translateX(62%) translateY(-5px) scale(1.03); }
}

@media (prefers-reduced-motion: reduce) {
  .v2-bv-fill,
  .flock-layer,
  .v2-vinyl-sticker {
    transition: none;
  }
}
</style>
