<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, ref } from 'vue'
import BenchmarkChart from './BenchmarkChart.vue'
import { latestRun } from '../benchHistory'

const dataset = latestRun.data
const allSummary = dataset.summary.all

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
  }>(),
  { lang: 'en' },
)

const isZh = computed(() => props.lang === 'zh')

interface QuickStartOption {
  id: 'python' | 'cli' | 'agent' | 'live'
  label: string
  prompt: string
  isAgent?: boolean
  cmd: string
  hint: string
  links?: { text: string; href: string; external?: boolean }[]
}

const quickStartOptions = computed<QuickStartOption[]>(() => [
  {
    id: 'python',
    label: 'Python',
    prompt: '$',
    cmd: 'pip install pygoose',
    hint: isZh.value
      ? 'Python 3.10+ · 零依赖 · 内置原生引擎'
      : 'Python 3.10+ · zero deps · native engine',
    links: [
      { text: 'PyPI ↗', href: 'https://pypi.org/project/pygoose/', external: true },
    ],
  },
  {
    id: 'cli',
    label: 'CLI',
    prompt: '$',
    cmd: 'curl -fsSL https://goosedb.org/install.sh | sh',
    hint: isZh.value
      ? 'Linux / macOS Apple Silicon · SHA-256 校验'
      : 'Linux & macOS arm64 · SHA-256 verified',
    links: [
      { text: isZh.value ? '查看脚本' : 'install.sh', href: withBase('/install.sh'), external: true },
    ],
  },
  {
    id: 'agent',
    label: 'Agent',
    prompt: '›',
    isAgent: true,
    cmd: isZh.value
      ? '阅读 https://goosedb.org/skill.md，为当前环境安装并配置 GooseDB。'
      : 'Read https://goosedb.org/skill.md and install GooseDB for this workspace.',
    hint: isZh.value
      ? '发给 Claude Code、Codex、Cursor 等 Agent'
      : 'Paste into Claude Code, Codex, or Cursor',
    links: [
      { text: 'skill.md', href: withBase('/skill.md'), external: true },
      { text: 'llms.txt', href: withBase('/llms.txt'), external: true },
    ],
  },
  {
    id: 'live',
    label: isZh.value ? '在线试跑' : 'Live API',
    prompt: '$',
    cmd: `curl -sS https://play.goosedb.org/api/v1/jobs -H 'Content-Type: application/json' -d '{"sql":"CALL tpch(6)","wait_ms":15000}'`,
    hint: isZh.value
      ? '免安装 · play.goosedb.org TPC-H SF1（600 万行）'
      : 'Zero install · live TPC-H SF1 (6M rows) sandbox',
  },
])

const activeQs = ref(0)
const qsTabs = ref<HTMLElement>()
const selectedQs = computed(() => quickStartOptions.value[activeQs.value])
const installState = ref<'idle' | 'ok' | 'err'>('idle')
let installTimer: ReturnType<typeof setTimeout> | undefined

function selectQs(index: number) {
  activeQs.value = index
  installState.value = 'idle'
  clearTimeout(installTimer)
}

function moveQsTab(event: KeyboardEvent, index: number) {
  const n = quickStartOptions.value.length
  const targets: Record<string, number> = {
    ArrowLeft: (index + n - 1) % n,
    ArrowRight: (index + 1) % n,
    Home: 0,
    End: n - 1,
  }
  const next = targets[event.key]
  if (next === undefined) return
  event.preventDefault()
  selectQs(next)
  qsTabs.value?.querySelector<HTMLButtonElement>(`#home-qs-tab-${next}`)?.focus()
}

async function copyInstall() {
  clearTimeout(installTimer)
  const index = activeQs.value
  try {
    await navigator.clipboard.writeText(selectedQs.value.cmd)
    if (activeQs.value === index) {
      installState.value = 'ok'
      installTimer = setTimeout(() => { installState.value = 'idle' }, 2200)
    }
  } catch {
    if (activeQs.value === index) installState.value = 'err'
  }
}

type TokenKind = 'plain' | 'kw' | 'str' | 'fn' | 'num' | 'punct'
interface CodeToken {
  t: TokenKind
  v: string
}
interface CodeExample {
  label: string
  language: string
  code: string
  lines: CodeToken[][]
  outputLabel: string
  outputMeta: string
  output: string[]
}

const examples = computed<CodeExample[]>(() => [
  {
    label: 'Python',
    language: 'Python',
    code: `import pygoose

pygoose.sql("""
    SELECT r_name FROM sample.tpch.region ORDER BY r_name
""").show()`,
    lines: [
      [{ t: 'kw', v: 'import' }, { t: 'plain', v: ' pygoose' }],
      [],
      [{ t: 'plain', v: 'pygoose.' }, { t: 'fn', v: 'sql' }, { t: 'punct', v: '(' }, { t: 'str', v: '"""' }],
      [{ t: 'str', v: '    SELECT r_name FROM sample.tpch.region ORDER BY r_name' }],
      [{ t: 'str', v: '"""' }, { t: 'punct', v: ').' }, { t: 'fn', v: 'show' }, { t: 'punct', v: '()' }],
    ],
    outputLabel: isZh.value ? '输出' : 'OUTPUT',
    outputMeta: isZh.value ? '进程内 · 5 行' : 'in-process · 5 rows',
    output: [
      '+-------------+',
      '| r_name      |',
      '+-------------+',
      '| AFRICA      |',
      '| AMERICA     |',
      '| ASIA        |',
      '| EUROPE      |',
      '| MIDDLE EAST |',
      '+-------------+',
    ],
  },
  {
    label: isZh.value ? '集群' : 'Cluster',
    language: 'Python',
    code: `import pygoose

with pygoose.connect("https://play.goosedb.org") as db:
    db.sql("CALL tpch(6)").show()`,
    lines: [
      [{ t: 'kw', v: 'import' }, { t: 'plain', v: ' pygoose' }],
      [],
      [
        { t: 'kw', v: 'with' }, { t: 'plain', v: ' pygoose.' }, { t: 'fn', v: 'connect' },
        { t: 'punct', v: '(' }, { t: 'str', v: '"https://play.goosedb.org"' }, { t: 'punct', v: ') ' },
        { t: 'kw', v: 'as' }, { t: 'plain', v: ' db' }, { t: 'punct', v: ':' },
      ],
      [
        { t: 'plain', v: '    db.' }, { t: 'fn', v: 'sql' }, { t: 'punct', v: '(' },
        { t: 'str', v: '"CALL tpch(6)"' },
        { t: 'punct', v: ').' }, { t: 'fn', v: 'show' }, { t: 'punct', v: '()' },
      ],
    ],
    outputLabel: isZh.value ? '远端结果' : 'REMOTE RESULT',
    outputMeta: isZh.value ? 'SF1 · 600 万行 · 0.53s' : 'SF1 · 6M rows · 0.53s',
    output: [
      '+----------------+',
      '| revenue        |',
      '+----------------+',
      '| 110912969.8061 |',
      '+----------------+',
      '(1 row · Arrow IPC)',
    ],
  },
  {
    label: 'CLI',
    language: 'Shell',
    code: `goose sql "COPY (SELECT * FROM sample.tpch.orders) TO './orders.parquet'"
goose sql --format jsonl "SELECT o_orderpriority, COUNT(*) AS n FROM './orders.parquet' GROUP BY 1 ORDER BY 1"

goose sql --endpoint https://play.goosedb.org "CALL tpch(6)"`,
    lines: [
      [{ t: 'fn', v: 'goose' }, { t: 'plain', v: ' sql ' }, { t: 'str', v: '"COPY (SELECT * FROM sample.tpch.orders) TO \'./orders.parquet\'"' }],
      [
        { t: 'fn', v: 'goose' }, { t: 'plain', v: ' sql ' }, { t: 'kw', v: '--format' }, { t: 'plain', v: ' jsonl ' },
        { t: 'str', v: '"SELECT o_orderpriority, COUNT(*) AS n FROM \'./orders.parquet\' GROUP BY 1 ORDER BY 1"' },
      ],
      [],
      [
        { t: 'fn', v: 'goose' }, { t: 'plain', v: ' sql ' }, { t: 'kw', v: '--endpoint' },
        { t: 'plain', v: ' https://play.goosedb.org ' }, { t: 'str', v: '"CALL tpch(6)"' },
      ],
    ],
    outputLabel: 'STDOUT (JSONL)',
    outputMeta: isZh.value ? '计时输出到 stderr' : 'timing on stderr',
    output: [
      '{"o_orderpriority":"1-URGENT","n":3012}',
      '{"o_orderpriority":"2-HIGH","n":2974}',
      '{"o_orderpriority":"3-MEDIUM","n":3003}',
      '{"o_orderpriority":"4-NOT SPECIFIED","n":2981}',
      '{"o_orderpriority":"5-LOW","n":3030}',
    ],
  },
  {
    label: 'Goosefile',
    language: 'Goosefile',
    code: `secret lake_s3 s3 {
  region            = "us-east-1"
  access_key_id     = env("LAKE_AWS_KEY_ID")
  secret_access_key = env("LAKE_AWS_SECRET")
}
mount lake iceberg "s3://warehouse/sales" { auth = secret.lake_s3 }`,
    lines: [
      [{ t: 'kw', v: 'secret' }, { t: 'plain', v: ' lake_s3 s3 ' }, { t: 'punct', v: '{' }],
      [{ t: 'plain', v: '  region            ' }, { t: 'punct', v: '=' }, { t: 'plain', v: ' ' }, { t: 'str', v: '"us-east-1"' }],
      [
        { t: 'plain', v: '  access_key_id     ' }, { t: 'punct', v: '=' }, { t: 'plain', v: ' ' },
        { t: 'fn', v: 'env' }, { t: 'punct', v: '(' }, { t: 'str', v: '"LAKE_AWS_KEY_ID"' }, { t: 'punct', v: ')' },
      ],
      [
        { t: 'plain', v: '  secret_access_key ' }, { t: 'punct', v: '=' }, { t: 'plain', v: ' ' },
        { t: 'fn', v: 'env' }, { t: 'punct', v: '(' }, { t: 'str', v: '"LAKE_AWS_SECRET"' }, { t: 'punct', v: ')' },
      ],
      [{ t: 'punct', v: '}' }],
      [
        { t: 'kw', v: 'mount' }, { t: 'plain', v: ' lake iceberg ' }, { t: 'str', v: '"s3://warehouse/sales"' },
        { t: 'punct', v: ' { ' }, { t: 'plain', v: 'auth ' }, { t: 'punct', v: '=' },
        { t: 'plain', v: ' secret.lake_s3 ' }, { t: 'punct', v: '}' },
      ],
    ],
    outputLabel: 'WORKSPACE PLAN',
    outputMeta: 'goose workspace check',
    output: [
      'Goosefile: OK',
      'secrets : lake_s3 (s3 · env)',
      'mounts  : lake -> iceberg',
      '          s3://warehouse/sales',
      'policy  : scoped auth, zero ambient env',
    ],
  },
])

const pillars = computed(() =>
  isZh.value
    ? [
        {
          index: '01',
          title: '有界执行与稳定契约',
          body: '单查询内存上限、扫描预算、自动 LZ4 磁盘落盘，并提供清晰的 v1.0 接口稳定性分层保证。',
          link: '/zh/guide/caching-and-spill',
          linkText: '内存与落盘',
          secondaryLink: '/zh/reference/stability',
          secondaryText: 'v1.0 稳定性',
        },
        {
          index: '02',
          title: '零改写弹性扩展',
          body: '同一套 SQL 与客户端 API，从进程内嵌入无缝扩展到可缩零的无状态集群，自动切换直连 TCP 或对象存储 Shuffle。',
          link: '/zh/guide/cluster/coordinator-and-workers',
          linkText: '协调与工作节点',
        },
        {
          index: '03',
          title: '直读开放湖仓格式',
          body: '向量化原地读写 Parquet、Apache Iceberg（v2/v3）、CSV、JSONL，并通过 Arrow PyCapsule 与 PyArrow / Polars 零拷贝互通。',
          link: '/zh/guide/data-sources',
          linkText: '数据源与格式',
        },
        {
          index: '04',
          title: '内置控制台与离线剖析',
          body: 'goose serve 内嵌零外链 Web Console，goose profile 一键导出单文件 HTML 算子时间线与 CPU 采样火焰图。',
          link: '/zh/guide/profiling',
          linkText: '性能剖析与可观测',
        },
      ]
    : [
        {
          index: '01',
          title: 'Bounded execution & contracts',
          body: 'Per-query memory caps, scan budgets, graceful LZ4 disk spill, and explicit Tier 1 v1.0 compatibility guarantees.',
          link: '/guide/caching-and-spill',
          linkText: 'Memory & spill',
          secondaryLink: '/reference/stability',
          secondaryText: 'v1.0 Stability',
        },
        {
          index: '02',
          title: 'Zero-rewrite scale-out',
          body: 'Move the exact same SQL and client code from in-process execution to stateless scale-to-zero workers over TCP or object storage.',
          link: '/guide/cluster/coordinator-and-workers',
          linkText: 'Coordinator & workers',
        },
        {
          index: '03',
          title: 'Direct on open formats',
          body: 'Vectorized reads and writes over Parquet, Apache Iceberg (v2/v3), CSV, and JSONL with zero-copy Arrow C Stream interop.',
          link: '/guide/data-sources',
          linkText: 'Data sources',
        },
        {
          index: '04',
          title: 'Built-in Console & profiling',
          body: 'Air-gapped Web Console embedded in goose serve, plus offline self-contained HTML operator timelines and sampled CPU stacks.',
          link: '/guide/profiling',
          linkText: 'Profiling & observability',
        },
      ],
)

const scaleOutStats = computed(() =>
  isZh.value
    ? [
        {
          value: '449.8 s',
          badge: '1.83× · 117/121 胜',
          label: '1 TB 单机冷读（121 题）',
          sub: '1 × i8g.8xlarge · 32 核 NVMe · 峰值内存低 62–71%',
        },
        {
          value: '246.0 s',
          badge: '4m 06s · 0 落盘',
          label: '1 TB 16 节点冷读 S3（TPC-H 22 题）',
          sub: '16 × i8g.2xlarge · 128 核 · 约 $0.21 Spot 算力',
        },
        {
          value: '1.03 B/s',
          badge: 'Q01 5.85 s',
          label: '16 节点冷 S3 峰值吞吐',
          sub: '60 亿行 lineitem · 全程逐行精确校验',
        },
      ]
    : [
        {
          value: '449.8 s',
          badge: '1.83× · 117/121 wins',
          label: '1 TB single-node cold NVMe (121 queries)',
          sub: '1 × i8g.8xlarge · 32 cores · 62–71% lower peak RSS',
        },
        {
          value: '246.0 s',
          badge: '4m 06s · 0 spill',
          label: '1 TB 16-node cold S3 (TPC-H 22)',
          sub: '16 × i8g.2xlarge · 128 cores · ~$0.21 Spot compute',
        },
        {
          value: '1.03 B/s',
          badge: '5.85 s Q01',
          label: '16-node cold S3 peak throughput',
          sub: '6B lineitem rows · verified row for row',
        },
      ],
)

const totalWallDeltaPct = (
  ((allSummary.goose_total_s - allSummary.duck_total_s) / allSummary.duck_total_s) *
  100
).toFixed(1)

const benchKpis = computed(() => [
  {
    value: `${allSummary.goose_total_s.toFixed(1)} s`,
    badge: `${totalWallDeltaPct}%`,
    label: isZh.value ? '121 题 SF100 冷读总耗时' : '121 cold SF100 Parquet queries',
    featured: true,
  },
  {
    value: `${(1 / allSummary.geomean_ratio).toFixed(2)}×`,
    badge: `${allSummary.goose_wins}/${allSummary.count}`,
    label: isZh.value ? '几何平均提速' : 'Geomean speedup',
    featured: false,
  },
  {
    value: `${allSummary.rss_geomean_ratio.toFixed(2)}×`,
    badge: isZh.value ? '0 落盘' : '0 spill',
    label: isZh.value ? '峰值内存对比基线' : 'Peak RSS vs baseline',
    featured: false,
  },
])

const active = ref(0)
const tabs = ref<HTMLElement>()
const selected = computed(() => examples.value[active.value])
const copyStatus = ref('')
let copyTimer: ReturnType<typeof setTimeout> | undefined

function selectExample(index: number) {
  active.value = index
  copyStatus.value = ''
}

function moveTab(event: KeyboardEvent, index: number) {
  const n = examples.value.length
  const targets: Record<string, number> = {
    ArrowLeft: (index + n - 1) % n,
    ArrowRight: (index + 1) % n,
    Home: 0,
    End: n - 1,
  }
  const next = targets[event.key]
  if (next === undefined) return
  event.preventDefault()
  selectExample(next)
  tabs.value?.querySelector<HTMLButtonElement>(`#docs-example-tab-${next}`)?.focus()
}

async function copyExample() {
  clearTimeout(copyTimer)
  const index = active.value
  try {
    await navigator.clipboard.writeText(selected.value.code)
    if (active.value === index) {
      copyStatus.value = isZh.value ? '已复制' : 'Copied'
      copyTimer = setTimeout(() => { copyStatus.value = '' }, 2000)
    }
  } catch {
    if (active.value === index) copyStatus.value = isZh.value ? '请手动复制' : 'Select to copy'
  }
}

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
      : 'Credit-based backpressure and zero-copy Direct TCP / object-store shuffle.',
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
      : 'Columnar vectorized Rust operators tuned to saturate every CPU core and cache line.',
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
      : 'Strict memory cap enforcement with graceful LZ4 grace-hash spill — zero OOM surprises.',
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
  <div class="console-home">
    <!-- Band 1: Hero Stage -->
    <section class="hero-stage" aria-labelledby="home-heading">
      <div class="hero-grid-mask bg-engineering-grid" aria-hidden="true" />
      <div class="hero-glow" aria-hidden="true" />
      <div class="hero-inner">
        <div class="home-hero">
          <div class="hero-kicker font-tech-label">
            <span class="kicker-led" aria-hidden="true" />
            <span>{{ isZh ? '开源 RUST SQL 引擎' : 'OPEN-SOURCE RUST SQL ENGINE' }}</span>
          </div>
          <h1 id="home-heading" class="hero-headline font-display">
            Goose<span>DB</span>
          </h1>
          <p class="home-lead">
            {{
              isZh
                ? '一套引擎，从一只鹅到一群鹅。'
                : 'One engine to run them all — from a single goose to a flock.'
            }}
          </p>
          <div class="home-actions">
            <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')" class="btn-goosedb-primary">
              {{ isZh ? '快速上手' : 'Get Started' }} <span class="btn-arrow" aria-hidden="true">→</span>
            </a>
            <a href="https://github.com/GeeseLabs/GooseDB" class="btn btn-github" target="_blank" rel="noopener noreferrer">
              <svg class="github-mark" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
                <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27s1.36.09 2 .27c1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0 0 16 8c0-4.42-3.58-8-8-8Z" />
              </svg>
              GitHub <span aria-hidden="true">↗</span>
            </a>
          </div>

          <div class="qs-box" :class="{ 'is-agent': selectedQs.isAgent }">
            <div
              ref="qsTabs"
              class="qs-tabs"
              role="tablist"
              :aria-label="isZh ? '选择一条命令上手方式' : 'Choose a one-command quickstart'"
            >
              <button
                v-for="(opt, idx) in quickStartOptions"
                :id="`home-qs-tab-${idx}`"
                :key="opt.id"
                type="button"
                class="qs-tab"
                :class="{ active: activeQs === idx, 'is-agent-tab': opt.isAgent }"
                role="tab"
                :aria-selected="activeQs === idx"
                :aria-controls="`home-qs-panel-${idx}`"
                :tabindex="activeQs === idx ? 0 : -1"
                @click="selectQs(idx)"
                @keydown="moveQsTab($event, idx)"
              >
                <span v-if="opt.isAgent" class="qs-agent-dot" aria-hidden="true" />
                {{ opt.label }}
              </button>
            </div>

            <div
              :id="`home-qs-panel-${activeQs}`"
              class="qs-panel"
              role="tabpanel"
              :aria-labelledby="`home-qs-tab-${activeQs}`"
            >
              <div class="qs-cmd-row">
                <span class="qs-prompt" :class="{ 'is-agent': selectedQs.isAgent }" aria-hidden="true">
                  {{ selectedQs.prompt }}
                </span>
                <code class="qs-cmd" :title="selectedQs.cmd">{{ selectedQs.cmd }}</code>
                <button
                  type="button"
                  class="pip-copy-btn"
                  :class="{ 'is-ok': installState === 'ok', 'is-err': installState === 'err' }"
                  :aria-label="isZh ? `复制 ${selectedQs.label} 命令` : `Copy ${selectedQs.label} command`"
                  @click="copyInstall"
                >
                  {{
                    installState === 'ok'
                      ? (isZh ? '已复制' : 'Copied')
                      : installState === 'err'
                        ? (isZh ? '手动复制' : 'Select')
                        : (isZh ? '复制' : 'Copy')
                  }}
                </button>
              </div>
              <div class="qs-meta">
                <span class="qs-hint">{{ selectedQs.hint }}</span>
                <span v-if="selectedQs.links?.length" class="qs-links">
                  <a
                    v-for="link in selectedQs.links"
                    :key="link.href"
                    :href="link.href"
                    class="qs-link"
                    :target="link.external ? '_blank' : undefined"
                    :rel="link.external ? 'noopener noreferrer' : undefined"
                  >
                    {{ link.text }}
                  </a>
                </span>
              </div>
            </div>

            <span class="sr-only" role="status" aria-live="polite">
              {{
                installState === 'ok'
                  ? (isZh ? `已复制 ${selectedQs.label} 命令` : `Copied ${selectedQs.label} command`)
                  : installState === 'err'
                    ? (isZh ? '复制失败，请手动选中命令复制' : 'Clipboard unavailable; select command to copy')
                    : ''
              }}
            </span>
          </div>
        </div>

        <div class="hero-focal">
          <div class="hero-studio-stage">
            <span class="stage-crosshair stage-ch-tl" aria-hidden="true" />
            <span class="stage-crosshair stage-ch-tr" aria-hidden="true" />
            <span class="stage-crosshair stage-ch-bl" aria-hidden="true" />
            <span class="stage-crosshair stage-ch-br" aria-hidden="true" />

            <div class="stage-oled-bar">
              <span class="stage-oled-left">
                <span class="stage-led-ok" aria-hidden="true" />
                <span>ENGINE · READY</span>
              </span>
              <span class="stage-oled-right">SF1000 · 0 SPILL</span>
            </div>

            <div class="stage-mascot-wrap">
              <img
                :src="withBase('/brand/mascot-builder-vest.webp')"
                :alt="
                  isZh
                    ? 'GooseDB 首席系统架构鹅：戴安全帽、穿反光背心、端咖啡夹文件板'
                    : 'GooseDB Chief Systems Goose — hard hat, reflective vest, coffee, and clipboard'
                "
                class="stage-mascot-img"
                width="390"
                height="760"
                loading="eager"
              />
            </div>

            <div class="stage-laser-rule" aria-hidden="true" />
            <div class="stage-foot">
              <span class="font-tech-label">ENG-00 · CHIEF SYSTEMS GOOSE</span>
              <span class="stage-vu" aria-hidden="true">
                <i class="on" /><i class="on" /><i class="on" /><i class="on" /><i class="on" />
                <i class="on" /><i class="on" /><i class="peak" /><i /><i />
              </span>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- Band 1.5: Interactive 5-Layer z-index Muscle Construction Flock -->
    <section class="home-section flock-crew-section" aria-labelledby="flock-crew-heading">
      <div class="section-head">
        <div>
          <span class="section-kicker font-tech-label">
            {{ isZh ? '// 施工鹅群 · 5 层独立 WORKER' : '// FLOCK CREW · BUILDING FAST' }}
          </span>
          <h2 id="flock-crew-heading">
            {{ isZh ? '五只工兵鹅，一条 SQL 计划。' : 'Five specialists, one SQL plan.' }}
          </h2>
        </div>
        <span class="flock-wip-pill font-tech-label">
          <span class="flock-wip-led" aria-hidden="true" />
          {{ isZh ? '高速迭代 · 暂勿用于生产' : 'WIP · NON-PRODUCTION' }}
        </span>
      </div>

      <div class="flock-stage-shell">
        <div class="flock-stage-grid bg-engineering-grid" aria-hidden="true" />
        <div class="flock-stage-canvas" role="group" :aria-label="isZh ? 'GooseDB 5 层 Worker 鹅群阵容' : 'GooseDB 5-layer Worker Flock'">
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
            <img :src="member.src" :alt="member.alt" class="flock-layer-img" loading="eager" />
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
    </section>

    <!-- Band 2: Interactive Code Workbench -->
    <section class="home-section workbench-section" aria-labelledby="examples-heading">
      <div class="section-head">
        <div>
          <span class="section-kicker font-tech-label">
            {{ isZh ? '// 一套接口，本地到集群' : '// ONE ENGINE, EVERY MODE' }}
          </span>
          <h2 id="examples-heading">{{ isZh ? '同一条 SQL，本地或集群。' : 'Same SQL, local or clustered.' }}</h2>
        </div>
        <a class="inline-link" :href="withBase(isZh ? '/zh/guide/local-to-cluster' : '/guide/local-to-cluster')">
          {{ isZh ? '本地到集群指南 →' : 'Local to cluster →' }}
        </a>
      </div>

      <div class="card workbench-card">
        <header class="workbench-bar">
          <div
            ref="tabs"
            class="tabs"
            role="tablist"
            :aria-label="isZh ? 'GooseDB 代码示例' : 'GooseDB code examples'"
          >
            <button
              v-for="(example, index) in examples"
              :id="`docs-example-tab-${index}`"
              :key="example.label"
              type="button"
              class="tab-btn"
              :class="{ active: active === index }"
              role="tab"
              :aria-selected="active === index"
              :aria-controls="`docs-example-panel-${index}`"
              :tabindex="active === index ? 0 : -1"
              @click="selectExample(index)"
              @keydown="moveTab($event, index)"
            >
              {{ example.label }}
            </button>
          </div>

          <div class="workbench-meta">
            <span class="example-language">{{ selected.language }}</span>
            <button
              class="btn btn-sm example-copy-btn"
              :class="{ 'is-ok': !!copyStatus }"
              type="button"
              :aria-label="isZh ? `复制 ${selected.label} 示例代码` : `Copy ${selected.label} example code`"
              @click="copyExample"
            >
              {{ copyStatus || (isZh ? '复制' : 'Copy') }}
            </button>
          </div>
        </header>

        <div
          v-for="(example, index) in examples"
          v-show="active === index"
          :id="`docs-example-panel-${index}`"
          :key="example.label"
          class="workbench-panel wb-split"
          role="tabpanel"
          :aria-labelledby="`docs-example-tab-${index}`"
          tabindex="0"
        >
          <pre class="wb-pre"><code><span v-for="(line, lineIdx) in example.lines" :key="lineIdx" class="wb-line"><span class="wb-ln" aria-hidden="true">{{ lineIdx + 1 }}</span><span class="wb-code"><template v-if="line.length === 0">&nbsp;</template><span v-for="(tok, tokIdx) in line" :key="tokIdx" :class="tok.t !== 'plain' ? `wb-tok-${tok.t}` : undefined">{{ tok.v }}</span></span></span></code></pre>
          <aside class="wb-output" :aria-label="example.outputLabel">
            <div class="wb-output-head">
              <span class="font-tech-label">{{ example.outputLabel }}</span>
              <span class="wb-output-meta">{{ example.outputMeta }}</span>
            </div>
            <pre class="wb-output-pre"><code>{{ example.output.join('\n') }}</code></pre>
          </aside>
        </div>
        <span class="sr-only" role="status" aria-live="polite">{{ copyStatus }}</span>
      </div>
    </section>

    <!-- Band 3: Architecture Continuum + 3 Scannable Pillars -->
    <section id="continuum" class="home-section" aria-labelledby="continuum-heading">
      <div class="section-head">
        <div>
          <span class="section-kicker font-tech-label">{{ isZh ? '// 架构设计' : '// ARCHITECTURE' }}</span>
          <h2 id="continuum-heading">
            {{ isZh ? '一只鹅，或一群鹅。' : 'One goose, or a flock.' }}
          </h2>
        </div>
        <a :href="withBase(isZh ? '/zh/architecture/' : '/architecture/')" class="inline-link">
          {{ isZh ? '架构与设计取舍 →' : 'Architecture & trade-offs →' }}
        </a>
      </div>

      <div class="card continuum-card">
        <div class="scale-diagram">
          <svg viewBox="0 0 900 184" fill="none" aria-hidden="true">
            <defs>
              <symbol id="bd-goose-solid" viewBox="0 0 32 32">
                <path
                  d="M23.8 5.9 C25.9 6.6 28.2 7.3 30.3 8.1 C31.0 8.3 31.0 9.1 30.3 9.3 C28.6 9.8 26.4 9.8 24.0 9.7 C23.4 8.5 23.4 7.1 23.8 5.9 Z"
                  fill="var(--beak)"
                />
                <path
                  fill-rule="evenodd"
                  clip-rule="evenodd"
                  d="M24.2 6.0 C23.3 3.9 21.5 2.8 19.4 2.8 C16.8 2.8 15.2 4.7 15.4 7.2 C15.6 9.5 17.0 11.4 16.8 14.4 C16.6 17.8 13.8 20.0 9.6 20.4 C6.6 20.6 4.0 19.8 2.2 18.6 C1.6 18.2 1.2 18.8 1.6 19.6 C3.0 22.8 6.0 26.8 11.4 28.4 C16.8 30.0 22.8 29.2 26.0 25.8 C28.0 23.6 27.8 20.4 25.0 18.2 C22.2 16.2 20.8 14.2 21.2 12.0 C21.6 10.4 22.7 9.8 24.4 9.7 Z M19.3 6.0 a1.15 1.15 0 1 1 2.3 0 a1.15 1.15 0 1 1 -2.3 0 Z"
                  fill="var(--ink)"
                />
              </symbol>
              <symbol id="bd-goose-elastic" viewBox="0 0 32 32">
                <path
                  d="M23.8 5.9 C25.9 6.6 28.2 7.3 30.3 8.1 C31.0 8.3 31.0 9.1 30.3 9.3 C28.6 9.8 26.4 9.8 24.0 9.7 C23.4 8.5 23.4 7.1 23.8 5.9 Z"
                  fill="var(--beak)"
                  opacity=".85"
                />
                <path
                  d="M24.2 6.0 C23.3 3.9 21.5 2.8 19.4 2.8 C16.8 2.8 15.2 4.7 15.4 7.2 C15.6 9.5 17.0 11.4 16.8 14.4 C16.6 17.8 13.8 20.0 9.6 20.4 C6.6 20.6 4.0 19.8 2.2 18.6 C1.6 18.2 1.2 18.8 1.6 19.6 C3.0 22.8 6.0 26.8 11.4 28.4 C16.8 30.0 22.8 29.2 26.0 25.8 C28.0 23.6 27.8 20.4 25.0 18.2 C22.2 16.2 20.8 14.2 21.2 12.0 C21.6 10.4 22.7 9.8 24.4 9.7 Z"
                  fill="var(--accent-soft)"
                  stroke="var(--accent)"
                  stroke-width="0.95"
                  stroke-dasharray="2.6 1.8"
                />
                <circle cx="20.45" cy="6.0" r="1.15" fill="var(--accent)" />
              </symbol>
            </defs>
            <g stroke="var(--accent)" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
              <path d="M242 92H412 M488 92H654 M554 92l44-54h56 M554 92l44 54h56" />
              <circle cx="554" cy="92" r="4.5" fill="var(--accent)" />
              <circle cx="554" cy="92" r="10" stroke-opacity="0.28" stroke-width="1.5" />
              <path d="M336 86l7 6-7 6 M640 86l7 6-7 6" />
            </g>

            <!-- In-process laptop -->
            <g stroke="var(--ink)" stroke-width="2.2" stroke-linejoin="round">
              <rect x="74" y="42" width="156" height="98" rx="9" fill="var(--bg)" />
              <path d="M74 140l-16 11h188l-16-11" fill="var(--surface-subtle)" />
            </g>
            <use href="#bd-goose-solid" x="118" y="57" width="68" height="68" />

            <!-- Coordinator -->
            <rect
              x="412"
              y="54"
              width="76"
              height="76"
              rx="15"
              fill="var(--accent-soft)"
              stroke="var(--accent)"
              stroke-width="1.5"
              stroke-dasharray="5 5"
            />
            <rect
              x="424"
              y="66"
              width="52"
              height="52"
              rx="9"
              fill="var(--bg)"
              stroke="var(--ink)"
              stroke-width="2.2"
            />
            <use href="#bd-goose-solid" x="432" y="74" width="36" height="36" />

            <!-- Stateless Workers -->
            <g v-for="(y, wIdx) in [38, 92, 146]" :key="y" :transform="`translate(654 ${y})`">
              <rect
                y="-21"
                width="192"
                height="42"
                rx="8"
                :fill="wIdx === 2 ? 'var(--accent-soft)' : 'var(--bg)'"
                :stroke="wIdx === 2 ? 'var(--accent)' : 'var(--ink)'"
                :stroke-width="wIdx === 2 ? '1.6' : '2'"
                :stroke-dasharray="wIdx === 2 ? '5 4' : undefined"
              />
              <use
                :href="wIdx === 2 ? '#bd-goose-elastic' : '#bd-goose-solid'"
                x="14"
                y="-15"
                width="30"
                height="30"
              />
              <path
                d="M66 0h76"
                :stroke="wIdx === 2 ? 'var(--accent)' : 'var(--border-strong)'"
                stroke-width="2"
                stroke-linecap="round"
                :stroke-opacity="wIdx === 2 ? '0.55' : '0.7'"
              />
              <circle
                cx="168"
                cy="0"
                r="4"
                :fill="wIdx === 2 ? 'none' : 'var(--accent)'"
                :stroke="wIdx === 2 ? 'var(--accent)' : 'none'"
                stroke-width="1.6"
              />
            </g>
          </svg>

          <div class="scale-labels">
            <span>{{ isZh ? '进程内' : 'In-process' }}</span>
            <span>{{ isZh ? '协调节点' : 'Coordinator' }}</span>
            <span>{{ isZh ? '无状态节点' : 'Workers' }}</span>
          </div>
        </div>
      </div>

      <div class="pillar-grid">
        <article v-for="item in pillars" :key="item.index" class="card pillar-card">
          <span class="pillar-idx font-tech-label">{{ item.index }}</span>
          <h3>{{ item.title }}</h3>
          <p>{{ item.body }}</p>
          <div class="pillar-links">
            <a :href="withBase(item.link)" class="inline-link pillar-link">
              {{ item.linkText }} <span aria-hidden="true">→</span>
            </a>
            <a
              v-if="item.secondaryLink"
              :href="withBase(item.secondaryLink)"
              class="inline-link pillar-link pillar-link-muted"
            >
              {{ item.secondaryText }} <span aria-hidden="true">→</span>
            </a>
          </div>
        </article>
      </div>
    </section>

    <!-- Band 4: Single-Node & 1 TB Scale-Out Benchmarks -->
    <section id="benchmarks" class="home-section" aria-labelledby="benchmark-heading">
      <div class="section-head">
        <div>
          <span class="section-kicker font-tech-label">
            {{ isZh ? '// 性能基准 · 100 GB 到 1 TB' : '// BENCHMARKS · 100 GB TO 1 TB' }}
          </span>
          <h2 id="benchmark-heading">
            {{ isZh ? '先跑满单核，再无损扩展到 1 TB。' : 'Fast per core, proven to 1 TB.' }}
          </h2>
        </div>
        <div class="bench-head-links">
          <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')" class="inline-link">
            {{ isZh ? '完整报告 →' : 'Full report →' }}
          </a>
          <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')" class="inline-link">
            {{ isZh ? '复现协议 →' : 'Reproduce protocol →' }}
          </a>
        </div>
      </div>

      <dl class="home-kpi-strip" :aria-label="isZh ? '核心性能指标' : 'Headline benchmark metrics'">
        <div
          v-for="kpi in benchKpis"
          :key="kpi.label"
          class="card home-kpi-tile"
          :class="{ 'is-featured': kpi.featured }"
        >
          <dd class="home-kpi-head">
            <span class="home-kpi-val font-display">{{ kpi.value }}</span>
            <span class="home-kpi-badge">{{ kpi.badge }}</span>
          </dd>
          <dt class="home-kpi-label">{{ kpi.label }}</dt>
        </div>
      </dl>

      <BenchmarkChart :lang="lang" :show-table-link="false" :hide-kpis="true" :compact="true" />

      <div class="card scaleout-card">
        <div class="scaleout-head">
          <span class="font-tech-label scaleout-kicker">
            {{ isZh ? '// SF1000 · 1 TB 单机与 16 节点实测' : '// SF1000 · 1 TB SINGLE-NODE & 16-NODE S3' }}
          </span>
          <a
            :href="withBase(isZh ? '/zh/blog/2026/scaling-to-one-terabyte' : '/blog/2026/scaling-to-one-terabyte')"
            class="inline-link"
          >
            {{ isZh ? '阅读 1 TB 性能报告 →' : 'Read 1 TB benchmark post →' }}
          </a>
        </div>
        <dl class="scaleout-grid" :aria-label="isZh ? '1 TB 扩展性指标' : '1 TB scale-out metrics'">
          <div v-for="stat in scaleOutStats" :key="stat.label" class="scaleout-item">
            <dd class="scaleout-val-row">
              <span class="scaleout-val font-display">{{ stat.value }}</span>
              <span class="home-kpi-badge">{{ stat.badge }}</span>
            </dd>
            <dt class="scaleout-label">{{ stat.label }}</dt>
            <dd class="scaleout-sub">{{ stat.sub }}</dd>
          </div>
        </dl>
      </div>
    </section>

    <!-- Band 4.5: 10% Die-Cut Vinyl Sticker Strip -->
    <section class="home-section sticker-strip-section" aria-label="GeeseLabs Vinyl Sticker Pack">
      <div class="sticker-strip-bar">
        <span class="font-tech-label sticker-strip-label">
          {{ isZh ? '// GEESELABS 实验室贴纸 · 10% 街头冷幽默' : '// GEESELABS VINYL PACK · BUILT BY SYSTEMS ENGINEERS' }}
        </span>
        <div class="sticker-row">
          <img
            v-for="sticker in streetStickers"
            :key="sticker.id"
            :src="sticker.src"
            :alt="sticker.alt"
            class="vinyl-sticker"
            :style="{ '--tilt': sticker.tilt }"
            loading="lazy"
          />
        </div>
      </div>
    </section>

    <!-- Band 5: GeeseLabs Footer -->
    <footer class="geeselabs-footer" :aria-label="isZh ? '站点页脚' : 'Site footer'">
      <div class="geeselabs-org-panel">
        <div class="geeselabs-lockups">
          <img :src="withBase('/brand/goosedb-lockup-dark.svg')" class="footer-lockup dark-only" height="32" alt="GooseDB by GeeseLabs" />
          <img :src="withBase('/lockup-horizontal.svg')" class="footer-lockup light-only" height="32" alt="GooseDB by GeeseLabs" />
        </div>
        <div class="geeselabs-formation">
          <img :src="withBase('/brand/geeselabs-v-formation-dark.svg')" class="dark-only" width="60" height="42" alt="" />
          <img :src="withBase('/brand/geeselabs-v-formation-light.svg')" class="light-only" width="60" height="42" alt="" />
          <span class="font-tech-label">
            {{ isZh ? '由 GeeseLabs 构建' : 'Built by GeeseLabs' }} · Apache-2.0 ·
            <a :href="withBase(isZh ? '/zh/feed.xml' : '/feed.xml')" class="footer-rss-link">RSS</a>
          </span>
        </div>
      </div>

      <nav class="footer-columns" :aria-label="isZh ? '文档入口' : 'Documentation links'">
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '开始使用' : 'GET STARTED' }}</span>
          <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')">{{ isZh ? '快速上手' : 'Quickstart' }}</a>
          <a :href="withBase(isZh ? '/zh/guide/installation' : '/guide/installation')">{{ isZh ? '安装与构建' : 'Installation' }}</a>
          <a :href="withBase(isZh ? '/zh/guide/' : '/guide/')">{{ isZh ? '文档总览' : 'Documentation' }}</a>
          <a :href="withBase(isZh ? '/zh/guide/embed/python' : '/guide/embed/python')">Python (pygoose)</a>
          <a :href="withBase(isZh ? '/zh/guide/cluster/coordinator-and-workers' : '/guide/cluster/coordinator-and-workers')">{{ isZh ? '集群与无状态 Worker' : 'Cluster & Workers' }}</a>
        </div>
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '引擎与基准' : 'ENGINE & SPECS' }}</span>
          <a :href="withBase(isZh ? '/zh/reference/' : '/reference/')">{{ isZh ? '参考手册' : 'Reference' }}</a>
          <a :href="withBase(isZh ? '/zh/reference/stability' : '/reference/stability')">{{ isZh ? 'v1.0 稳定性契约' : 'v1.0 Stability' }}</a>
          <a :href="withBase(isZh ? '/zh/architecture/' : '/architecture/')">{{ isZh ? '系统架构' : 'Architecture' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')">{{ isZh ? '基准测试' : 'Benchmarks' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')">{{ isZh ? '复现指南' : 'Reproduce' }}</a>
        </div>
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '实验室与社区' : 'PROJECT' }}</span>
          <a :href="withBase(isZh ? '/zh/blog/' : '/blog/')">{{ isZh ? '博客' : 'Blog' }}</a>
          <a :href="withBase(isZh ? '/zh/contributing/' : '/contributing/')">{{ isZh ? '参与贡献' : 'Contributing' }}</a>
          <a :href="withBase('/skill.md')" target="_blank" rel="noopener noreferrer">Agent Skill (skill.md)</a>
          <a :href="withBase('/llms.txt')" target="_blank" rel="noopener noreferrer">llms.txt</a>
          <a href="https://github.com/GeeseLabs/GooseDB" target="_blank" rel="noopener noreferrer">GitHub ↗</a>
        </div>
      </nav>
    </footer>
  </div>
</template>

<style scoped>
.console-home {
  overflow-x: clip;
}

/* Hero Studio Stage (20% Hardware Studio + Chief Systems Goose) */
.hero-studio-stage {
  position: relative;
  border: 1px solid var(--border);
  border-radius: var(--radius-lg, 10px);
  background: var(--surface);
  overflow: hidden;
  display: flex;
  flex-direction: column;
}

.stage-crosshair {
  position: absolute;
  width: 10px;
  height: 10px;
  border-color: var(--border-strong);
  opacity: 0.65;
  pointer-events: none;
  z-index: 2;
}
.stage-ch-tl { top: 44px; left: 10px; border-top: 1px solid; border-left: 1px solid; }
.stage-ch-tr { top: 44px; right: 10px; border-top: 1px solid; border-right: 1px solid; }
.stage-ch-bl { bottom: 42px; left: 10px; border-bottom: 1px solid; border-left: 1px solid; }
.stage-ch-br { bottom: 42px; right: 10px; border-bottom: 1px solid; border-right: 1px solid; }

.stage-oled-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 9px 14px;
  background: var(--gl-surface-recess, #14161B);
  border-bottom: 1px solid var(--border);
  color: #D8DCE5;
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 600;
  letter-spacing: 0.06em;
  font-variant-numeric: tabular-nums;
}

.stage-oled-left {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  color: #F2F3F5;
}

.stage-oled-right {
  color: #8E95A5;
}

.stage-led-ok {
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background: var(--gl-led-ok, #38D389);
  box-shadow: 0 0 8px rgba(56, 211, 137, 0.7);
}

.stage-mascot-wrap {
  position: relative;
  display: flex;
  align-items: flex-end;
  justify-content: center;
  padding: 18px 20px 6px;
  min-height: 310px;
  background:
    radial-gradient(ellipse 68% 60% at 50% 62%, var(--accent-soft), transparent 72%),
    linear-gradient(to right, var(--grid-line) 1px, transparent 1px),
    linear-gradient(to bottom, var(--grid-line) 1px, transparent 1px);
  background-size: 100% 100%, 24px 24px, 24px 24px;
}

.stage-mascot-img {
  width: auto;
  height: 296px;
  max-width: 100%;
  object-fit: contain;
  display: block;
  filter: drop-shadow(0 14px 20px rgba(0, 0, 0, 0.22));
  transition: transform 280ms var(--gl-ease-swiss, cubic-bezier(0.22, 1, 0.36, 1));
}

.hero-studio-stage:hover .stage-mascot-img {
  transform: translateY(-4px);
}

.stage-laser-rule {
  height: 2px;
  background: linear-gradient(90deg, transparent, var(--beak, #FF5C00) 24%, var(--beak, #FF5C00) 76%, transparent);
  opacity: 0.9;
}

.stage-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 8px 14px;
  background: var(--surface-subtle);
}

.stage-vu {
  display: inline-flex;
  align-items: center;
  gap: 3px;
}

.stage-vu i {
  display: block;
  width: 3px;
  height: 10px;
  border-radius: 1px;
  background: var(--border-strong);
  opacity: 0.45;
}

.stage-vu i.on {
  background: var(--gl-series-2, #49A89C);
  opacity: 0.92;
}

.stage-vu i.peak {
  background: var(--beak, #FF5C00);
  opacity: 1;
}

/* Band 1.5: Interactive 5-Layer z-index Muscle Construction Flock */
.flock-crew-section {
  padding-top: 2.25rem;
}

.flock-wip-pill {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  padding: 5px 11px;
  border-radius: 4px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--ink-2);
  white-space: nowrap;
}

.flock-wip-led {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--beak, #FF5C00);
  box-shadow: 0 0 7px rgba(255, 92, 0, 0.65);
}

.flock-stage-shell {
  position: relative;
  border: 1px solid var(--border);
  border-radius: var(--radius-lg, 10px);
  background: var(--surface);
  overflow: hidden;
}

.flock-stage-grid {
  position: absolute;
  inset: 0 0 110px 0;
  pointer-events: none;
  opacity: 0.7;
}

.flock-stage-canvas {
  position: relative;
  height: 360px;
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
    filter 220ms ease,
    opacity 220ms ease;
  outline: none;
}

.flock-layer-img {
  display: block;
  width: auto;
  height: var(--layer-h, 290px);
  max-width: none;
  object-fit: contain;
  filter: drop-shadow(0 12px 18px rgba(0, 0, 0, 0.24));
  pointer-events: none;
}

.flock-layer-w1 {
  --layer-h: 274px;
  transform: translateX(-228%);
}

.flock-layer-w2 {
  --layer-h: 294px;
  transform: translateX(-138%);
}

.flock-layer-chief {
  --layer-h: 322px;
  transform: translateX(-50%);
}

.flock-layer-w3 {
  --layer-h: 294px;
  transform: translateX(38%);
}

.flock-layer-w4 {
  --layer-h: 274px;
  transform: translateX(132%);
}

.flock-layer:hover,
.flock-layer:focus-visible,
.flock-layer.is-active {
  z-index: 6;
}

.flock-layer-w1.is-active,
.flock-layer-w1:hover { transform: translateX(-228%) translateY(-10px) scale(1.03); }
.flock-layer-w2.is-active,
.flock-layer-w2:hover { transform: translateX(-138%) translateY(-10px) scale(1.03); }
.flock-layer-chief.is-active,
.flock-layer-chief:hover { transform: translateX(-50%) translateY(-10px) scale(1.03); }
.flock-layer-w3.is-active,
.flock-layer-w3:hover { transform: translateX(38%) translateY(-10px) scale(1.03); }
.flock-layer-w4.is-active,
.flock-layer-w4:hover { transform: translateX(132%) translateY(-10px) scale(1.03); }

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
  border-color: var(--beak, #FF5C00);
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
  border-color: var(--beak, #FF5C00);
  background: rgba(255, 92, 0, 0.14);
  color: #FFFFFF;
}

.flock-chip-code {
  font-family: var(--font-mono);
  font-size: 11px;
  font-weight: 700;
  color: var(--beak, #FF5C00);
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
  font-family: var(--font-display);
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

/* Band 4.5: 10% Die-Cut Vinyl Sticker Strip */
.sticker-strip-section {
  padding-top: 1rem;
  padding-bottom: 1rem;
}

.sticker-strip-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 16px;
  padding: 16px 20px;
  border: 1px solid var(--border);
  border-radius: var(--radius-lg, 10px);
  background: var(--surface);
}

.sticker-strip-label {
  flex-shrink: 0;
}

.sticker-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: center;
  gap: 14px;
}

.vinyl-sticker {
  height: 60px;
  width: auto;
  object-fit: contain;
  transform: rotate(var(--tilt, 0deg));
  filter: drop-shadow(0 4px 8px rgba(0, 0, 0, 0.18));
  transition: transform 220ms var(--gl-ease-swiss, cubic-bezier(0.22, 1, 0.36, 1));
}

.vinyl-sticker:hover {
  transform: rotate(0deg) translateY(-4px) scale(1.08);
}

@media (max-width: 960px) {
  .flock-stage-canvas {
    height: 290px;
  }
  .flock-layer-w1 { --layer-h: 215px; transform: translateX(-200%); }
  .flock-layer-w2 { --layer-h: 232px; transform: translateX(-124%); }
  .flock-layer-chief { --layer-h: 256px; transform: translateX(-50%); }
  .flock-layer-w3 { --layer-h: 232px; transform: translateX(24%); }
  .flock-layer-w4 { --layer-h: 215px; transform: translateX(104%); }

  .flock-layer-w1.is-active, .flock-layer-w1:hover { transform: translateX(-200%) translateY(-6px) scale(1.03); }
  .flock-layer-w2.is-active, .flock-layer-w2:hover { transform: translateX(-124%) translateY(-6px) scale(1.03); }
  .flock-layer-chief.is-active, .flock-layer-chief:hover { transform: translateX(-50%) translateY(-6px) scale(1.03); }
  .flock-layer-w3.is-active, .flock-layer-w3:hover { transform: translateX(24%) translateY(-6px) scale(1.03); }
  .flock-layer-w4.is-active, .flock-layer-w4:hover { transform: translateX(104%) translateY(-6px) scale(1.03); }

  .flock-telemetry-bar {
    grid-template-columns: minmax(0, 1fr);
  }
  .flock-telemetry-readout {
    border-left: 0;
    border-top: 1px solid rgba(255, 255, 255, 0.1);
    padding-left: 0;
    padding-top: 12px;
  }
}

@media (max-width: 640px) {
  .stage-mascot-wrap {
    min-height: 250px;
  }
  .stage-mascot-img {
    height: 238px;
  }
  .flock-stage-canvas {
    height: 220px;
  }
  .flock-layer-w1 { --layer-h: 156px; transform: translateX(-178%); }
  .flock-layer-w2 { --layer-h: 170px; transform: translateX(-114%); }
  .flock-layer-chief { --layer-h: 192px; transform: translateX(-50%); }
  .flock-layer-w3 { --layer-h: 170px; transform: translateX(14%); }
  .flock-layer-w4 { --layer-h: 156px; transform: translateX(82%); }

  .flock-layer-w1.is-active, .flock-layer-w1:hover { transform: translateX(-178%) translateY(-5px) scale(1.03); }
  .flock-layer-w2.is-active, .flock-layer-w2:hover { transform: translateX(-114%) translateY(-5px) scale(1.03); }
  .flock-layer-chief.is-active, .flock-layer-chief:hover { transform: translateX(-50%) translateY(-5px) scale(1.03); }
  .flock-layer-w3.is-active, .flock-layer-w3:hover { transform: translateX(14%) translateY(-5px) scale(1.03); }
  .flock-layer-w4.is-active, .flock-layer-w4:hover { transform: translateX(82%) translateY(-5px) scale(1.03); }

  .vinyl-sticker {
    height: 48px;
  }
}

@media (prefers-reduced-motion: reduce) {
  .stage-mascot-img,
  .flock-layer,
  .vinyl-sticker {
    transition: none;
  }
}
</style>
