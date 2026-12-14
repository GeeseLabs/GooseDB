<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, ref } from 'vue'
import BenchmarkChart from './BenchmarkChart.vue'
import BrandDrawing from './BrandDrawing.vue'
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
      ? 'Python 3.10+ · 零第三方依赖 · 内置原生引擎'
      : 'Python 3.10+ · zero deps · bundles native engine',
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
      ? 'Linux x86_64/arm64 与 macOS Apple Silicon · SHA-256 校验'
      : 'Linux & macOS Apple Silicon · SHA-256 verified',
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
      ? '发给 Claude Code、Codex、Cursor 或任意编程 Agent'
      : 'Paste into Claude Code, Codex, Cursor, or any coding agent',
    links: [
      { text: 'skill.md', href: withBase('/skill.md'), external: true },
      { text: 'llms.txt', href: withBase('/llms.txt'), external: true },
    ],
  },
  {
    id: 'live',
    label: isZh.value ? '在线试跑' : 'Live API',
    prompt: '$',
    cmd: `curl -sS https://play.goosedb.org/api/v1/jobs -H 'Content-Type: application/json' -d '{"sql":"SELECT r_name FROM sample.tpch.region ORDER BY 1","wait_ms":15000}'`,
    hint: isZh.value
      ? '免安装 · 直连 play.goosedb.org 只读 Serverless 沙箱'
      : 'Zero install · read-only serverless sandbox at play.goosedb.org',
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
  },
  {
    label: isZh.value ? '集群' : 'Cluster',
    language: 'Python',
    code: `import pygoose

with pygoose.connect("http://127.0.0.1:8080") as db:
    db.sql("SELECT r_name FROM sample.tpch.region ORDER BY r_name").show()`,
    lines: [
      [{ t: 'kw', v: 'import' }, { t: 'plain', v: ' pygoose' }],
      [],
      [
        { t: 'kw', v: 'with' }, { t: 'plain', v: ' pygoose.' }, { t: 'fn', v: 'connect' },
        { t: 'punct', v: '(' }, { t: 'str', v: '"http://127.0.0.1:8080"' }, { t: 'punct', v: ') ' },
        { t: 'kw', v: 'as' }, { t: 'plain', v: ' db' }, { t: 'punct', v: ':' },
      ],
      [
        { t: 'plain', v: '    db.' }, { t: 'fn', v: 'sql' }, { t: 'punct', v: '(' },
        { t: 'str', v: '"SELECT r_name FROM sample.tpch.region ORDER BY r_name"' },
        { t: 'punct', v: ').' }, { t: 'fn', v: 'show' }, { t: 'punct', v: '()' },
      ],
    ],
  },
  {
    label: 'CLI',
    language: 'Shell',
    code: `goose "COPY (SELECT * FROM sample.tpch.orders) TO './orders.parquet'"
goose "SELECT o_orderpriority, COUNT(*) FROM './orders.parquet' GROUP BY 1"

goose sql --endpoint http://127.0.0.1:8080 "SELECT COUNT(*) FROM sample.tpch.region"`,
    lines: [
      [{ t: 'fn', v: 'goose' }, { t: 'plain', v: ' ' }, { t: 'str', v: '"COPY (SELECT * FROM sample.tpch.orders) TO \'./orders.parquet\'"' }],
      [{ t: 'fn', v: 'goose' }, { t: 'plain', v: ' ' }, { t: 'str', v: '"SELECT o_orderpriority, COUNT(*) FROM \'./orders.parquet\' GROUP BY 1"' }],
      [],
      [
        { t: 'fn', v: 'goose' }, { t: 'plain', v: ' sql ' }, { t: 'kw', v: '--endpoint' },
        { t: 'plain', v: ' http://127.0.0.1:8080 ' }, { t: 'str', v: '"SELECT COUNT(*) FROM sample.tpch.region"' },
      ],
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
  },
])

const pillars = computed(() =>
  isZh.value
    ? [
        {
          index: '01',
          title: '有界执行',
          body: '单查询内存上限、扫描预算与自动磁盘落盘。',
          link: '/zh/guide/caching-and-spill',
          linkText: '内存与落盘',
        },
        {
          index: '02',
          title: '零改写弹性扩展',
          body: '从进程内嵌入式无缝扩展至可缩零的无状态集群。',
          link: '/zh/guide/cluster/coordinator-and-workers',
          linkText: '协调与工作节点',
        },
        {
          index: '03',
          title: '直读开放格式',
          body: '直连 Parquet、Iceberg、CSV/JSON 与零拷贝 Arrow 流。',
          link: '/zh/guide/data-sources',
          linkText: '数据源与格式',
        },
      ]
    : [
        {
          index: '01',
          title: 'Bounded execution',
          body: 'Memory caps, scan budgets, and graceful disk spill.',
          link: '/guide/caching-and-spill',
          linkText: 'Memory & spill',
        },
        {
          index: '02',
          title: 'Zero-rewrite scale-out',
          body: 'Embedded in-process to stateless scale-to-zero workers.',
          link: '/guide/cluster/coordinator-and-workers',
          linkText: 'Coordinator & workers',
        },
        {
          index: '03',
          title: 'Direct on open formats',
          body: 'Parquet, Iceberg, CSV/JSON, and zero-copy Arrow streams.',
          link: '/guide/data-sources',
          linkText: 'Data sources',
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
          <BrandDrawing />
        </div>
      </div>
    </section>

    <!-- Band 2: Interactive Code Workbench -->
    <section class="home-section workbench-section" aria-labelledby="examples-heading">
      <div class="section-head">
        <div>
          <span class="section-kicker font-tech-label">{{ isZh ? '// 快速上手' : '// QUICKSTART' }}</span>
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
          class="workbench-panel"
          role="tabpanel"
          :aria-labelledby="`docs-example-tab-${index}`"
          tabindex="0"
        >
          <pre class="wb-pre"><code><span v-for="(line, lineIdx) in example.lines" :key="lineIdx" class="wb-line"><span class="wb-ln" aria-hidden="true">{{ lineIdx + 1 }}</span><span class="wb-code"><template v-if="line.length === 0">&nbsp;</template><span v-for="(tok, tokIdx) in line" :key="tokIdx" :class="tok.t !== 'plain' ? `wb-tok-${tok.t}` : undefined">{{ tok.v }}</span></span></span></code></pre>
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
          <a :href="withBase(item.link)" class="inline-link pillar-link">
            {{ item.linkText }} <span aria-hidden="true">→</span>
          </a>
        </article>
      </div>
    </section>

    <!-- Band 4: Single-Node Benchmark Showcase -->
    <section id="benchmarks" class="home-section" aria-labelledby="benchmark-heading">
      <div class="section-head">
        <div>
          <span class="section-kicker font-tech-label">
            {{ isZh ? '// 性能基准 · SF100' : '// BENCHMARKS · SF100' }}
          </span>
          <h2 id="benchmark-heading">
            {{ isZh ? '横向扩展之前，先跑满单核。' : 'Fast per core, before scale-out.' }}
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
          <span class="font-tech-label">{{ isZh ? '由 GeeseLabs 构建' : 'Built by GeeseLabs' }} · Apache-2.0</span>
        </div>
      </div>

      <nav class="footer-columns" :aria-label="isZh ? '文档入口' : 'Documentation links'">
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '开始使用' : 'GET STARTED' }}</span>
          <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')">{{ isZh ? '快速上手' : 'Quickstart' }}</a>
          <a :href="withBase(isZh ? '/zh/guide/' : '/guide/')">{{ isZh ? '文档总览' : 'Documentation' }}</a>
          <a :href="withBase(isZh ? '/zh/guide/embed/python' : '/guide/embed/python')">Python (pygoose)</a>
          <a :href="withBase(isZh ? '/zh/guide/cluster/coordinator-and-workers' : '/guide/cluster/coordinator-and-workers')">{{ isZh ? '集群与无状态 Worker' : 'Cluster & Workers' }}</a>
        </div>
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '引擎与基准' : 'ENGINE & SPECS' }}</span>
          <a :href="withBase(isZh ? '/zh/reference/' : '/reference/')">{{ isZh ? '参考手册' : 'Reference' }}</a>
          <a :href="withBase(isZh ? '/zh/architecture/' : '/architecture/')">{{ isZh ? '系统架构' : 'Architecture' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')">{{ isZh ? '基准测试' : 'Benchmarks' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')">{{ isZh ? '复现指南' : 'Reproduce' }}</a>
        </div>
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '实验室与社区' : 'PROJECT' }}</span>
          <a :href="withBase(isZh ? '/zh/blog/' : '/blog/')">{{ isZh ? '博客' : 'Blog' }}</a>
          <a :href="withBase(isZh ? '/zh/contributing/' : '/contributing/')">{{ isZh ? '参与贡献' : 'Contributing' }}</a>
          <a :href="withBase('/skill.md')" target="_blank" rel="noopener noreferrer">{{ isZh ? 'Agent Skill (skill.md)' : 'Agent Skill (skill.md)' }}</a>
          <a :href="withBase('/llms.txt')" target="_blank" rel="noopener noreferrer">llms.txt</a>
          <a href="https://github.com/GeeseLabs/GooseDB" target="_blank" rel="noopener noreferrer">GitHub ↗</a>
          <a :href="withBase(isZh ? '/zh/feed.xml' : '/feed.xml')">RSS</a>
        </div>
      </nav>
    </footer>
  </div>
</template>
