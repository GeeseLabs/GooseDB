<!--
  Copyright 2026 GooseDB Developers
  Licensed under the Apache License, Version 2.0
  Design System: GeeseLabs Design System v1.0 (GeeseLabs/goose-design@669dce4)
  70% Swiss Engineering Grid · 20% Hardware Terminal · 10% Brand Restraint
-->
<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import '../geeselabs-tokens.css'
import { allMatrixRuns, triggerPolicy, type MatrixQueryRow, type MatrixRun, type MatrixSuiteSummary } from '../matrixData'

const props = withDefaults(defineProps<{ lang?: 'en' | 'zh' }>(), { lang: 'en' })
const isZh = computed(() => props.lang === 'zh')

const selectedRunId = ref(allMatrixRuns[0]?.run_id ?? '')
const selectedSuite = ref<'all' | 'tpch' | 'tpcds'>('all')
const selectedMetric = ref<'time' | 'geomean' | 'rss' | 'spill'>('time')
const chartStyle = ref<'outline' | 'matte'>('outline')
const queryFilter = ref<'all' | 'tpch' | 'tpcds' | 'fast2x' | 'duck_wins' | 'oom_spill' | 'refactor'>('all')
const searchText = ref('')
const sortKey = ref<'id' | 'goose_s' | 'base_s' | 'duck_s' | 'speedup' | 'rss' | 'spill'>('id')
const sortAsc = ref(true)
const hoveredQueryId = ref<string | null>(null)
const pinnedQueryId = ref<string | null>(null)
const activeBayTab = ref<'diff' | 'import' | 'cold'>('diff')
const copiedBay = ref(false)

const currentRun = computed<MatrixRun>(
  () => allMatrixRuns.find((r) => r.run_id === selectedRunId.value) ?? allMatrixRuns[0],
)

const hasBaseArm = computed(() => Boolean(currentRun.value.base_revision))

const activeSummary = computed<MatrixSuiteSummary>(() => {
  const s = currentRun.value.summary
  if (selectedSuite.value === 'tpch' && s.tpch) return s.tpch
  if (selectedSuite.value === 'tpcds' && s.tpcds) return s.tpcds
  return s.all
})

const scaleGroups = computed(() => {
  const seen = new Map<string, MatrixRun[]>()
  for (const r of allMatrixRuns) {
    const key = `SF${r.scale_factor} · ${r.hardware.instance_type}`
    if (!seen.has(key)) seen.set(key, [])
    seen.get(key)!.push(r)
  }
  return Array.from(seen.entries()).map(([groupLabel, runs]) => ({
    groupLabel,
    latest: runs[0],
    runs,
  }))
})

const currentGroupRuns = computed(() => {
  const r = currentRun.value
  return allMatrixRuns
    .filter((x) => x.scale_factor === r.scale_factor && x.hardware.instance_type === r.hardware.instance_type)
    .slice()
    .reverse()
})

function selectRun(runId: string) {
  selectedRunId.value = runId
  pinnedQueryId.value = null
  hoveredQueryId.value = null
  if (typeof window !== 'undefined') {
    const url = new URL(window.location.href)
    if (runId === allMatrixRuns[0]?.run_id) url.searchParams.delete('run')
    else url.searchParams.set('run', runId)
    window.history.replaceState(window.history.state, '', url)
  }
}

onMounted(() => {
  const requested = new URL(window.location.href).searchParams.get('run')
  if (requested && allMatrixRuns.some((r) => r.run_id === requested)) {
    selectedRunId.value = requested
  }
})

type SeriesTone = 's1' | 's2' | 's3' | 's4'

interface EngineBar {
  id: string
  name: string
  sub: string
  value: number
  display: string
  badge: string
  tone: SeriesTone
  isPrimary: boolean
  hasOom?: boolean
  oomList?: string[]
  pct: number
}

const leaderboardBars = computed<EngineBar[]>(() => {
  const s = activeSummary.value
  const r = currentRun.value
  const raw: Omit<EngineBar, 'pct'>[] = []

  if (selectedMetric.value === 'time') {
    raw.push({
      id: 'goose',
      name: `GooseDB ${r.goose_revision}`,
      sub: isZh.value
        ? `${s.common_queries} 共同题总耗时（${s.goose_wins}/${s.total_queries} 胜）`
        : `${s.common_queries} common queries (${s.goose_wins}/${s.total_queries} wins)`,
      value: s.goose_total_common_s,
      display: `${s.goose_total_common_s.toFixed(1)} s`,
      badge: `${s.speedup_vs_duck.toFixed(2)}× ${isZh.value ? '更快' : 'faster'}`,
      tone: 's1',
      isPrimary: true,
    })
    if (hasBaseArm.value && s.base_total_s != null) {
      const delta = s.delta_vs_base_pct ?? 0
      raw.push({
        id: 'base',
        name: `GooseDB ${r.base_revision}`,
        sub: r.base_label ?? (isZh.value ? '重构前基线' : 'Pre-refactor baseline'),
        value: s.base_total_s,
        display: `${s.base_total_s.toFixed(1)} s`,
        badge: `${delta > 0 ? '+' : ''}${delta.toFixed(2)}% ${isZh.value ? '新/旧' : 'new/old'}`,
        tone: 's3',
        isPrimary: false,
      })
    }
    raw.push({
      id: 'duck',
      name: `DuckDB ${r.duckdb_version}`,
      sub:
        s.duck_failed.length > 0
          ? isZh.value
            ? `${s.common_queries} 题完成 · ${s.duck_failed.join(', ')} OOM 失败`
            : `${s.common_queries} completed · OOM on ${s.duck_failed.join(', ')}`
          : isZh.value
            ? `${s.common_queries} 题全部完成`
            : `${s.common_queries} completed`,
      value: s.duck_total_common_s,
      display: `${s.duck_total_common_s.toFixed(1)} s`,
      badge: `${(s.duck_total_common_s / Math.max(0.001, s.goose_total_common_s)).toFixed(2)}×`,
      tone: 's2',
      isPrimary: false,
      hasOom: s.duck_failed.length > 0,
      oomList: s.duck_failed,
    })
  } else if (selectedMetric.value === 'geomean') {
    const gRatio = s.geomean_goose_over_duck
    raw.push({
      id: 'goose',
      name: `GooseDB ${r.goose_revision}`,
      sub: isZh.value ? '逐题相对 DuckDB 几何平均（越低越快）' : 'Per-query geomean vs DuckDB (lower is faster)',
      value: gRatio,
      display: `${gRatio.toFixed(3)}×`,
      badge: `${(1 / Math.max(0.001, gRatio)).toFixed(2)}× ${isZh.value ? '更快' : 'faster'}`,
      tone: 's1',
      isPrimary: true,
    })
    raw.push({
      id: 'duck',
      name: `DuckDB ${r.duckdb_version}`,
      sub: isZh.value ? '基准线 (1.000×)' : 'Reference baseline (1.000×)',
      value: 1.0,
      display: '1.000×',
      badge: '1.00×',
      tone: 's2',
      isPrimary: false,
      hasOom: s.duck_failed.length > 0,
      oomList: s.duck_failed,
    })
  } else if (selectedMetric.value === 'rss') {
    const savedPct = s.duck_max_rss_gib > 0 ? (1 - s.goose_max_rss_gib / s.duck_max_rss_gib) * 100 : 0
    raw.push({
      id: 'goose',
      name: `GooseDB ${r.goose_revision}`,
      sub: isZh.value ? `全场最高单查询峰值内存（上限 ${r.memory_gib} GiB）` : `Highest single-query peak RSS (${r.memory_gib} GiB cap)`,
      value: s.goose_max_rss_gib,
      display: `${s.goose_max_rss_gib.toFixed(1)} GiB`,
      badge: `${savedPct >= 0 ? '-' : '+'}${Math.abs(savedPct).toFixed(0)}% RAM`,
      tone: 's1',
      isPrimary: true,
    })
    raw.push({
      id: 'duck',
      name: `DuckDB ${r.duckdb_version}`,
      sub:
        s.duck_failed.length > 0
          ? isZh.value
            ? `在 ${s.duck_failed.join(', ')} 撞上 ${r.memory_gib} GiB 触发 OOM`
            : `Hit ${r.memory_gib} GiB OOM on ${s.duck_failed.join(', ')}`
          : isZh.value
            ? '全场最高单查询峰值内存'
            : 'Highest single-query peak RSS',
      value: s.duck_max_rss_gib,
      display: `${s.duck_max_rss_gib.toFixed(1)} GiB`,
      badge: s.duck_failed.length > 0 ? 'OOM' : '1.00×',
      tone: 's2',
      isPrimary: false,
      hasOom: s.duck_failed.length > 0,
      oomList: s.duck_failed,
    })
  } else {
    const spillSaved = s.duck_total_spill_gib > 0 ? (1 - s.goose_total_spill_gib / s.duck_total_spill_gib) * 100 : 0
    raw.push({
      id: 'goose',
      name: `GooseDB ${r.goose_revision}`,
      sub: isZh.value ? '全套累计磁盘落盘量（有界溢出保护）' : 'Total disk spill across suite (bounded resilience)',
      value: s.goose_total_spill_gib,
      display: `${s.goose_total_spill_gib.toFixed(1)} GiB`,
      badge: s.goose_total_spill_gib <= 0 ? '0 B CLEAN' : s.duck_total_spill_gib > 0 ? `-${spillSaved.toFixed(0)}% spill` : '0 GiB',
      tone: s.goose_total_spill_gib > 0 ? 's4' : 's3',
      isPrimary: true,
    })
    raw.push({
      id: 'duck',
      name: `DuckDB ${r.duckdb_version}`,
      sub: isZh.value ? '全套累计磁盘落盘量' : 'Total disk spill across suite',
      value: s.duck_total_spill_gib,
      display: `${s.duck_total_spill_gib.toFixed(1)} GiB`,
      badge: s.duck_failed.length > 0 ? `+ ${s.duck_failed.join(', ')} OOM` : `${s.duck_total_spill_gib.toFixed(1)} GiB`,
      tone: 's2',
      isPrimary: false,
      hasOom: s.duck_failed.length > 0,
      oomList: s.duck_failed,
    })
  }

  const maxVal = Math.max(...raw.map((x) => x.value), 0.001)
  return raw.map((x) => ({
    ...x,
    pct: x.value <= 0 ? 2 : Math.max(4, (x.value / maxVal) * 100),
  }))
})

// Native SVG Skyline geometry with Y-axis hairlines (log2 scale)
const skylineQueries = computed(() => {
  const qs = currentRun.value.queries
  if (selectedSuite.value === 'all') return qs
  return qs.filter((q) => q.suite === selectedSuite.value)
})

const SKY_LEFT = 40
const SKY_RIGHT = 12
const SKY_STEP = 8.4
const SKY_H = 186
const SKY_BASE_Y = 132
const SKY_TOP_PAD = 18
const SKY_POS_LOG_MAX = 5.4 // ~42x
const SKY_NEG_LOG_MAX = 1.5 // ~0.35x

const skyViewWidth = computed(() => Math.max(SKY_LEFT + skylineQueries.value.length * SKY_STEP + SKY_RIGHT, 340))

function logY(ratio: number): number {
  const l = Math.log2(ratio)
  if (l >= 0) {
    return SKY_BASE_Y - (l / SKY_POS_LOG_MAX) * (SKY_BASE_Y - SKY_TOP_PAD)
  }
  return SKY_BASE_Y + (-l / SKY_NEG_LOG_MAX) * (SKY_H - SKY_BASE_Y - 14)
}

const skyGridLevels = [
  { label: '16×', y: logY(16) },
  { label: '4×', y: logY(4) },
  { label: '2×', y: logY(2) },
  { label: '1×', y: SKY_BASE_Y, axis: true },
  { label: '0.5×', y: logY(0.5) },
]

function skylineBarGeom(q: MatrixQueryRow) {
  if (q.duck_status !== 'ok') {
    return { y: SKY_TOP_PAD, h: SKY_BASE_Y - SKY_TOP_PAD, cls: 'bar-oom' }
  }
  const sp = q.speedup_vs_duck ?? 1.0
  const clamped = Math.max(0.38, Math.min(44, sp))
  const log2 = Math.log2(clamped)
  if (log2 >= 0) {
    const h = Math.max(3.5, (log2 / SKY_POS_LOG_MAX) * (SKY_BASE_Y - SKY_TOP_PAD))
    return { y: SKY_BASE_Y - h, h, cls: sp >= 2.0 ? 'bar-fast' : 'bar-win' }
  }
  const h = Math.max(3.5, (-log2 / SKY_NEG_LOG_MAX) * (SKY_H - SKY_BASE_Y - 14))
  return { y: SKY_BASE_Y, h, cls: 'bar-duck' }
}

const inspectedQuery = computed<MatrixQueryRow | null>(() => {
  const targetId = hoveredQueryId.value ?? pinnedQueryId.value
  if (targetId) {
    return skylineQueries.value.find((q) => q.id === targetId) ?? null
  }
  return (
    skylineQueries.value.find((q) => q.duck_status !== 'ok') ??
    skylineQueries.value.reduce<MatrixQueryRow | null>(
      (best, q) => ((q.speedup_vs_duck ?? 0) > (best?.speedup_vs_duck ?? 0) ? q : best),
      null,
    )
  )
})

function toggleSort(key: typeof sortKey.value) {
  if (sortKey.value === key) {
    sortAsc.value = !sortAsc.value
  } else {
    sortKey.value = key
    sortAsc.value = key === 'id'
  }
}

function sortArrow(key: typeof sortKey.value): string {
  if (sortKey.value !== key) return ''
  return sortAsc.value ? ' ▲' : ' ▼'
}

const filteredQueries = computed(() => {
  const term = searchText.value.trim().toLowerCase()
  let list = currentRun.value.queries.slice()

  if (queryFilter.value === 'tpch') list = list.filter((q) => q.suite === 'tpch')
  else if (queryFilter.value === 'tpcds') list = list.filter((q) => q.suite === 'tpcds')
  else if (queryFilter.value === 'fast2x') list = list.filter((q) => (q.speedup_vs_duck ?? 0) >= 2.0 || q.duck_status !== 'ok')
  else if (queryFilter.value === 'duck_wins') list = list.filter((q) => q.duck_status === 'ok' && (q.speedup_vs_duck ?? 1) < 1.0)
  else if (queryFilter.value === 'oom_spill')
    list = list.filter((q) => q.duck_status !== 'ok' || (q.goose_spill_gib ?? 0) > 0 || (q.duck_spill_gib ?? 0) > 0)
  else if (queryFilter.value === 'refactor')
    list = list.filter((q) => q.delta_vs_base_pct != null && Math.abs(q.delta_vs_base_pct) >= 5.0)

  if (term) {
    list = list.filter((q) => q.id.toLowerCase().includes(term) || q.suite.includes(term))
  }

  const dir = sortAsc.value ? 1 : -1
  list.sort((a, b) => {
    if (sortKey.value === 'id') {
      const so = (a.suite === 'tpch' ? 0 : 1) - (b.suite === 'tpch' ? 0 : 1)
      if (so !== 0) return so * dir
      return (parseInt(a.id.replace(/\D+/g, ''), 10) - parseInt(b.id.replace(/\D+/g, ''), 10)) * dir
    }
    const pick = (q: MatrixQueryRow): number => {
      switch (sortKey.value) {
        case 'goose_s':
          return q.goose_s ?? 1e9
        case 'base_s':
          return q.base_s ?? 1e9
        case 'duck_s':
          return q.duck_status === 'ok' ? (q.duck_s ?? 1e9) : 1e9
        case 'speedup':
          return q.duck_status !== 'ok' ? 1e6 : (q.speedup_vs_duck ?? 0)
        case 'rss':
          return q.goose_rss_gib ?? 0
        case 'spill':
          return (q.duck_spill_gib ?? 0) + (q.goose_spill_gib ?? 0)
        default:
          return 0
      }
    }
    return (pick(a) - pick(b)) * dir
  })

  return list
})

const bayCommands = computed(() => {
  const r = currentRun.value
  return {
    diff: `# Check if HEAD touched perf-relevant crates
python3 scripts/bench/m8gd_matrix_archive.py \\
  --check-diff --exit-code`,
    import: `# Import a completed cloud cold A/B run
python3 scripts/bench/m8gd_matrix_archive.py \\
  --import-ab SF${r.scale_factor}-tpch.json SF${r.scale_factor}-tpcds.json \\
  --run-id sf${r.scale_factor}-${r.hardware.instance_type.replace('.', '')}-<sha> \\
  --date YYYY-MM-DD`,
    cold: `# Run cold-cache paired parity (${r.threads}T / ${r.memory_gib} GiB)
python3 scripts/bench/paired_cold.py \\
  --scale ${r.scale_factor} --threads ${r.threads} \\
  --memory-gib ${r.memory_gib} --verify-mincore`,
  }
})

const activeBayText = computed(() => bayCommands.value[activeBayTab.value])

async function copyBayCommand() {
  try {
    await navigator.clipboard.writeText(activeBayText.value)
    copiedBay.value = true
    window.setTimeout(() => {
      copiedBay.value = false
    }, 1600)
  } catch {
    copiedBay.value = false
  }
}

function fmtSec(v: number | null | undefined): string {
  if (v == null) return '—'
  return v >= 10 ? `${v.toFixed(2)}s` : `${v.toFixed(3)}s`
}

function fmtPct(v: number | null | undefined): string {
  if (v == null) return '—'
  return `${v > 0 ? '+' : ''}${v.toFixed(1)}%`
}
</script>

<template>
  <div class="gl-bm-page" :class="{ 'is-matte': chartStyle === 'matte' }">
    <!-- 00 // SWISS ARCHITECTURAL HERO -->
    <header class="gl-bm-hero">
      <div class="gl-bm-container">
        <div class="gl-bm-topbar">
          <div class="gl-bm-brand">
            <svg width="20" height="20" viewBox="0 0 32 32" fill="none" aria-hidden="true">
              <path
                d="M23.8 5.9 C25.9 6.6 28.2 7.3 30.3 8.1 C31.0 8.3 31.0 9.1 30.3 9.3 C28.6 9.8 26.4 9.8 24.0 9.7 C23.4 8.5 23.4 7.1 23.8 5.9 Z"
                fill="var(--gl-brand-orange)"
              />
              <path
                fill-rule="evenodd"
                clip-rule="evenodd"
                d="M24.2 6.0 C23.3 3.9 21.5 2.8 19.4 2.8 C16.8 2.8 15.2 4.7 15.4 7.2 C15.6 9.5 17.0 11.4 16.8 14.4 C16.6 17.8 13.8 20.0 9.6 20.4 C6.6 20.6 4.0 19.8 2.2 18.6 C1.6 18.2 1.2 18.8 1.6 19.6 C3.0 22.8 6.0 26.8 11.4 28.4 C16.8 30.0 22.8 29.2 26.0 25.8 C28.0 23.6 27.8 20.4 25.0 18.2 C22.2 16.2 20.8 14.2 21.2 12.0 C21.6 10.4 22.7 9.8 24.4 9.7 Z M19.3 6.0 a1.15 1.15 0 1 1 2.3 0 a1.15 1.15 0 1 1 -2.3 0 Z"
                fill="currentColor"
              />
            </svg>
            <span class="gl-bm-unit">
              <span class="gl-led ok" />
              UNIT BM-01 // {{ isZh ? '云上冷读基准矩阵 · MINCORE=0' : 'COLD PARQUET MATRIX · MINCORE=0' }}
            </span>
          </div>
          <a class="gl-pill-btn" :href="isZh ? '/zh/benchmarks/' : '/benchmarks/'">
            {{ isZh ? '← SF100 详细报告' : '← SF100 Narrative' }}
          </a>
        </div>

        <div class="gl-bm-hero-grid">
          <div class="gl-bm-hero-copy">
            <h1 class="gl-bm-h1">
              {{ isZh ? 'GooseDB 性能基准矩阵' : 'GooseDB Benchmark Matrix' }}
            </h1>
            <p class="gl-bm-lead">
              {{
                isZh
                  ? '严格同硬件冷启动（drop_caches + mincore==0）、逐行结果校验、可追溯 Git SHA 与内存/落盘全指标。切换硬件档位与查询套件，实时检视全部 121 条 TPC-H 与 TPC-DS 查询。'
                  : 'Apples-to-apples cold-cache Parquet runs (drop_caches + mincore==0) with row-exact parity, peak RSS, and bounded disk spill accounting across all 121 TPC-H & TPC-DS queries.'
              }}
            </p>
          </div>
          <!-- 10% Brand Restraint: Two tactile technical stamps in Hero only -->
          <div class="gl-bm-hero-stamps" aria-hidden="true">
            <span class="gl-stamp accent">MINCORE == 0</span>
            <span class="gl-stamp">
              {{ activeSummary.goose_total_spill_gib <= 0 ? '0 B SPILL' : `PARITY ${activeSummary.total_queries}/${activeSummary.total_queries}` }}
            </span>
          </div>
        </div>

        <!-- Swiss Hairline Machine & Scale Selector Strip (Zero Nested Cards) -->
        <div class="gl-bm-hw-strip" role="tablist" :aria-label="isZh ? '选择硬件与规模' : 'Select hardware and scale'">
          <button
            v-for="grp in scaleGroups"
            :key="grp.groupLabel"
            type="button"
            role="tab"
            class="gl-bm-hw-cell"
            :class="{
              active:
                currentRun.scale_factor === grp.latest.scale_factor &&
                currentRun.hardware.instance_type === grp.latest.hardware.instance_type,
            }"
            :aria-selected="
              currentRun.scale_factor === grp.latest.scale_factor &&
              currentRun.hardware.instance_type === grp.latest.hardware.instance_type
            "
            @click="selectRun(grp.latest.run_id)"
          >
            <div class="gl-hw-top">
              <span class="gl-hw-scale">SF{{ grp.latest.scale_factor }}</span>
              <span class="gl-hw-ratio mono">{{ grp.latest.summary.all.speedup_vs_duck.toFixed(2) }}×</span>
            </div>
            <div class="gl-hw-name">{{ grp.latest.hardware.cloud }} {{ grp.latest.hardware.instance_type }}</div>
            <div class="gl-hw-spec mono">
              {{ grp.latest.hardware.vcpus }}c {{ grp.latest.hardware.cpu.split(' ')[0] }} · {{ grp.latest.hardware.ram_gib }} GiB ·
              {{ grp.runs.length }} {{ isZh ? '次归档' : grp.runs.length === 1 ? 'run' : 'runs' }}
            </div>
          </button>

          <div class="gl-bm-hw-cell is-slot" aria-disabled="true">
            <div class="gl-hw-top">
              <span class="gl-hw-scale muted">SF100 · DAILY</span>
              <span class="gl-hw-tag mono">{{ isZh ? '按需触发' : 'DIFF-GATED' }}</span>
            </div>
            <div class="gl-hw-name">AWS m8gd.4xlarge</div>
            <div class="gl-hw-spec mono">
              {{ isZh ? '16c · 64 GiB · 仅性能 crate 改动触发' : '16c · 64 GiB · Runs only on perf-crate diffs' }}
            </div>
          </div>
        </div>
      </div>
    </header>

    <main class="gl-bm-container gl-bm-main">
      <!-- ACTIVE RUN METADATA & 4-COLUMN SWISS KPI STRIP -->
      <section class="gl-bm-section gl-bm-meta-sec">
        <div class="gl-bm-meta-bar">
          <div class="gl-bm-meta-pills">
            <span class="gl-badge accent">SF{{ currentRun.scale_factor }}</span>
            <span class="gl-badge">{{ currentRun.hardware.cloud }} {{ currentRun.hardware.instance_type }}</span>
            <span class="gl-badge">{{ currentRun.threads }}T · {{ currentRun.memory_gib }} GiB CAP</span>
            <a
              class="gl-badge link"
              :href="`https://github.com/GeeseLabs/GooseDB/commit/${currentRun.goose_commit}`"
              target="_blank"
              rel="noopener"
            >
              GooseDB @ {{ currentRun.goose_revision }} ↗
            </a>
            <span class="gl-badge">DuckDB {{ currentRun.duckdb_version }}</span>
            <span class="gl-badge">{{ currentRun.date }}</span>
          </div>

          <div v-if="currentGroupRuns.length > 1" class="gl-bm-run-picker">
            <span class="gl-silkscreen">{{ isZh ? '归档版本' : 'ARCHIVE' }}</span>
            <div class="gl-seg">
              <button
                v-for="r in currentGroupRuns"
                :key="r.run_id"
                type="button"
                :class="{ active: r.run_id === currentRun.run_id }"
                @click="selectRun(r.run_id)"
              >
                {{ r.goose_revision }} · {{ r.date.slice(5) }}
              </button>
            </div>
          </div>
        </div>

        <div class="gl-kpi-strip">
          <div class="gl-kpi-cell">
            <div class="gl-kpi-label">{{ isZh ? '整体加速比 vs DuckDB' : 'OVERALL SPEEDUP VS DUCKDB' }}</div>
            <div class="gl-kpi-val accent mono">{{ activeSummary.speedup_vs_duck.toFixed(2) }}×</div>
            <div class="gl-kpi-sub mono">
              {{ activeSummary.goose_total_common_s.toFixed(1) }}s vs {{ activeSummary.duck_total_common_s.toFixed(1) }}s ·
              {{ isZh ? '几何平均' : 'geomean' }} {{ (1 / Math.max(0.001, activeSummary.geomean_goose_over_duck)).toFixed(2) }}×
            </div>
          </div>

          <div class="gl-kpi-cell">
            <div class="gl-kpi-label">{{ isZh ? '胜场与完成率' : 'QUERY WINS & RELIABILITY' }}</div>
            <div class="gl-kpi-val mono">
              {{ activeSummary.goose_wins }}<span class="gl-kpi-unit">/{{ activeSummary.total_queries }}</span>
            </div>
            <div class="gl-kpi-sub mono">
              <span v-if="activeSummary.duck_failed.length > 0" class="gl-badge err">
                <span class="gl-led err" />DuckDB OOM: {{ activeSummary.duck_failed.join(', ') }}
              </span>
              <span v-else class="gl-text-teal">
                {{ isZh ? `GooseDB 胜 ${activeSummary.goose_wins} · DuckDB 胜 ${activeSummary.duck_wins}` : `GooseDB ${activeSummary.goose_wins} · DuckDB ${activeSummary.duck_wins}` }}
              </span>
            </div>
          </div>

          <div class="gl-kpi-cell">
            <div class="gl-kpi-label">{{ isZh ? '全场峰值内存 (PEAK RSS)' : 'PEAK MEMORY (RSS)' }}</div>
            <div class="gl-kpi-val mono">
              {{ activeSummary.goose_max_rss_gib.toFixed(1) }}<span class="gl-kpi-unit"> GiB</span>
            </div>
            <div class="gl-kpi-sub mono">
              vs DuckDB {{ activeSummary.duck_max_rss_gib.toFixed(1) }} GiB
              <span v-if="activeSummary.duck_max_rss_gib > 0" class="gl-text-teal">
                (-{{ ((1 - activeSummary.goose_max_rss_gib / activeSummary.duck_max_rss_gib) * 100).toFixed(0) }}%)
              </span>
            </div>
          </div>

          <div class="gl-kpi-cell">
            <div class="gl-kpi-label">
              {{
                hasBaseArm && activeSummary.delta_vs_base_pct != null
                  ? isZh
                    ? '磁盘落盘 & 重构 A/B'
                    : 'DISK SPILL & REFACTOR A/B'
                  : isZh
                    ? '全套磁盘落盘量 (SPILL)'
                    : 'TOTAL DISK SPILL'
              }}
            </div>
            <div class="gl-kpi-val mono">
              {{ activeSummary.goose_total_spill_gib.toFixed(1) }}<span class="gl-kpi-unit"> GiB</span>
            </div>
            <div class="gl-kpi-sub mono">
              <span class="gl-led" :class="activeSummary.goose_total_spill_gib > 0 ? 'warn' : 'ok'" />
              vs {{ activeSummary.duck_total_spill_gib.toFixed(1) }} GiB
              <template v-if="hasBaseArm && activeSummary.delta_vs_base_pct != null">
                · <span class="gl-text-teal">{{ fmtPct(activeSummary.delta_vs_base_pct) }} vs {{ currentRun.base_revision }}</span>
              </template>
            </div>
          </div>
        </div>
      </section>

      <!-- 01 // ENGINE LEADERBOARD (LOW-GLARE MINERAL TINTED-OUTLINE BARS) -->
      <section class="gl-bm-section">
        <div class="gl-sec-head">
          <div>
            <div class="gl-sec-eyebrow">01 // {{ isZh ? '引擎对比排行榜' : 'ENGINE LEADERBOARD' }}</div>
            <h2 class="gl-h2">{{ isZh ? '同硬件冷启动多维对比' : 'Cold-Cache Multi-Metric Comparison' }}</h2>
          </div>

          <div class="gl-sec-controls">
            <div class="gl-tabs" role="tablist" :aria-label="isZh ? '查询套件' : 'Suite'">
              <button type="button" role="tab" :class="{ active: selectedSuite === 'all' }" @click="selectedSuite = 'all'">
                {{ isZh ? '全部 121Q' : 'All 121Q' }}
              </button>
              <button type="button" role="tab" :class="{ active: selectedSuite === 'tpch' }" @click="selectedSuite = 'tpch'">
                TPC-H 22Q
              </button>
              <button type="button" role="tab" :class="{ active: selectedSuite === 'tpcds' }" @click="selectedSuite = 'tpcds'">
                TPC-DS 99Q
              </button>
            </div>

            <div class="gl-seg" role="group" :aria-label="isZh ? '指标' : 'Metric'">
              <button type="button" :class="{ active: selectedMetric === 'time' }" @click="selectedMetric = 'time'">
                {{ isZh ? '总耗时' : 'Wall Time' }}
              </button>
              <button type="button" :class="{ active: selectedMetric === 'geomean' }" @click="selectedMetric = 'geomean'">
                {{ isZh ? '几何平均' : 'Geomean' }}
              </button>
              <button type="button" :class="{ active: selectedMetric === 'rss' }" @click="selectedMetric = 'rss'">
                Peak RSS
              </button>
              <button type="button" :class="{ active: selectedMetric === 'spill' }" @click="selectedMetric = 'spill'">
                Spill
              </button>
            </div>

            <div class="gl-seg" role="group" :aria-label="isZh ? '图表填充风格' : 'Chart fill style'">
              <button type="button" :class="{ active: chartStyle === 'outline' }" @click="chartStyle = 'outline'">
                {{ isZh ? '半透描边' : 'Tinted Outline' }}
              </button>
              <button type="button" :class="{ active: chartStyle === 'matte' }" @click="chartStyle = 'matte'">
                {{ isZh ? '哑光矿物' : 'Matte Mineral' }}
              </button>
            </div>
          </div>
        </div>

        <div class="gl-lb-list">
          <div v-for="bar in leaderboardBars" :key="bar.id" class="gl-lb-row">
            <div class="gl-lb-meta">
              <div class="gl-lb-name mono">
                <span :class="{ primary: bar.isPrimary }">{{ bar.name }}</span>
                <span v-if="bar.hasOom" class="gl-badge err">OOM: {{ bar.oomList?.join(', ') }}</span>
              </div>
              <div class="gl-lb-sub">{{ bar.sub }}</div>
            </div>

            <div class="gl-lb-track">
              <div class="gl-lb-bar" :class="`tone-${bar.tone}`" :style="{ width: `${bar.pct}%` }" />
            </div>

            <div class="gl-lb-val mono">
              <span class="gl-lb-num">{{ bar.display }}</span>
              <span class="gl-badge" :class="bar.hasOom ? 'err' : bar.isPrimary ? 'accent' : ''">{{ bar.badge }}</span>
            </div>
          </div>
        </div>
      </section>

      <!-- 02 // 121-QUERY SPEEDUP SKYLINE + RECESSED OLED QUERY INSPECTOR -->
      <section class="gl-bm-section">
        <div class="gl-sec-head">
          <div>
            <div class="gl-sec-eyebrow">02 // {{ isZh ? '逐题加速比频谱' : '121-QUERY SPEEDUP SPECTRUM' }}</div>
            <h2 class="gl-h2">{{ isZh ? '对数坐标加速比天际线（悬停或点击定位）' : 'Log-Scale Speedup Skyline (Hover or Click)' }}</h2>
          </div>
          <div class="gl-sky-legend mono">
            <span><i class="gl-lg lg-s1" />{{ isZh ? 'GooseDB ≥2×' : 'GooseDB ≥2×' }}</span>
            <span><i class="gl-lg lg-s3" />{{ isZh ? 'GooseDB 1–2×' : 'GooseDB 1–2×' }}</span>
            <span><i class="gl-lg lg-s2" />{{ isZh ? 'DuckDB 更快' : 'DuckDB faster' }}</span>
            <span><i class="gl-lg lg-err" />{{ isZh ? 'DuckDB OOM / GooseDB 稳过' : 'DuckDB OOM / GooseDB OK' }}</span>
          </div>
        </div>

        <!-- 20% Hardware Studio: Compact OLED Telemetry Readout Strip -->
        <div v-if="inspectedQuery" class="gl-oled-strip mono">
          <div class="gl-oled-ch">
            <span class="gl-led" :class="inspectedQuery.duck_status !== 'ok' ? 'err' : 'ok'" />
            <span>CH-02 // {{ inspectedQuery.id }}</span>
            <span class="gl-oled-suite">{{ inspectedQuery.suite.toUpperCase() }}</span>
          </div>
          <div class="gl-oled-metrics">
            <span>
              <em>GOOSE</em>
              <strong>{{ fmtSec(inspectedQuery.goose_s) }}</strong>
            </span>
            <span v-if="hasBaseArm && inspectedQuery.base_s != null">
              <em>{{ currentRun.base_revision }}</em>
              <strong>{{ fmtSec(inspectedQuery.base_s) }} ({{ fmtPct(inspectedQuery.delta_vs_base_pct) }})</strong>
            </span>
            <span>
              <em>DUCK</em>
              <strong v-if="inspectedQuery.duck_status === 'ok'">{{ fmtSec(inspectedQuery.duck_s) }}</strong>
              <strong v-else class="is-err">OOM ({{ currentRun.memory_gib }}G)</strong>
            </span>
            <span>
              <em>RATIO</em>
              <strong v-if="inspectedQuery.duck_status !== 'ok'" class="is-err">GOOSE ONLY</strong>
              <strong v-else :class="(inspectedQuery.speedup_vs_duck ?? 1) >= 1 ? 'is-accent' : ''">
                {{ (inspectedQuery.speedup_vs_duck ?? 1).toFixed(2) }}×
              </strong>
            </span>
            <span>
              <em>RSS</em>
              <strong>
                {{ inspectedQuery.goose_rss_gib != null ? `${inspectedQuery.goose_rss_gib.toFixed(1)}G` : '—' }} /
                {{ inspectedQuery.duck_status === 'ok' && inspectedQuery.duck_rss_gib != null ? `${inspectedQuery.duck_rss_gib.toFixed(1)}G` : 'OOM' }}
              </strong>
            </span>
            <span>
              <em>SPILL</em>
              <strong>
                {{ inspectedQuery.goose_spill_gib != null ? `${inspectedQuery.goose_spill_gib.toFixed(1)}G` : '0.0G' }} /
                {{ inspectedQuery.duck_status === 'ok' && inspectedQuery.duck_spill_gib != null ? `${inspectedQuery.duck_spill_gib.toFixed(1)}G` : '—' }}
              </strong>
            </span>
          </div>
        </div>

        <!-- Native Low-Glare SVG Spectrum -->
        <div class="gl-sky-frame">
          <svg
            :viewBox="`0 0 ${skyViewWidth} ${SKY_H}`"
            class="gl-sky-svg"
            :class="{ 'has-hover': hoveredQueryId !== null }"
            preserveAspectRatio="none"
            @mouseleave="hoveredQueryId = null"
          >
            <!-- Horizontal 1px hairlines + right-aligned Y-axis monospace labels -->
            <g v-for="lvl in skyGridLevels" :key="lvl.label">
              <line
                :x1="SKY_LEFT"
                :y1="lvl.y"
                :x2="skyViewWidth - SKY_RIGHT"
                :y2="lvl.y"
                :class="lvl.axis ? 'gl-svg-axis' : 'gl-svg-grid'"
              />
              <text :x="SKY_LEFT - 6" :y="lvl.y + 3.5" text-anchor="end" class="gl-svg-ylabel">
                {{ lvl.label }}
              </text>
            </g>

            <!-- Bars: default tinted-outline, hover dims siblings -->
            <g v-for="(q, idx) in skylineQueries" :key="q.id">
              <rect
                :x="SKY_LEFT + 4 + idx * SKY_STEP"
                :y="skylineBarGeom(q).y"
                width="6"
                :height="skylineBarGeom(q).h"
                rx="1.5"
                class="gl-sky-bar"
                :class="[skylineBarGeom(q).cls, { active: inspectedQuery?.id === q.id }]"
                @mouseenter="hoveredQueryId = q.id"
                @click="
                  pinnedQueryId = pinnedQueryId === q.id ? null : q.id;
                  searchText = pinnedQueryId ? q.id : ''
                "
              />
            </g>
          </svg>
        </div>
      </section>

      <!-- 03 // FULL 121-QUERY SWISS ARCHITECTURAL MATRIX TABLE -->
      <section class="gl-bm-section">
        <div class="gl-sec-head">
          <div>
            <div class="gl-sec-eyebrow">03 // {{ isZh ? '逐题数据矩阵' : 'PER-QUERY DATA MATRIX' }}</div>
            <h2 class="gl-h2">
              {{
                isZh
                  ? `全量查询明细（${filteredQueries.length} / ${currentRun.queries.length}）`
                  : `All Queries (${filteredQueries.length} / ${currentRun.queries.length})`
              }}
            </h2>
          </div>

          <div class="gl-table-search-wrap">
            <input
              v-model="searchText"
              type="search"
              class="gl-input mono"
              :placeholder="isZh ? '筛选 Q21, DS72, DS78...' : 'Filter Q21, DS72, DS78...'"
            />
          </div>
        </div>

        <div class="gl-filter-row">
          <button type="button" class="gl-pill-btn" :class="{ solid: queryFilter === 'all' }" @click="queryFilter = 'all'">
            {{ isZh ? '全部' : 'All' }} ({{ currentRun.queries.length }})
          </button>
          <button type="button" class="gl-pill-btn" :class="{ solid: queryFilter === 'tpch' }" @click="queryFilter = 'tpch'">
            TPC-H
          </button>
          <button type="button" class="gl-pill-btn" :class="{ solid: queryFilter === 'tpcds' }" @click="queryFilter = 'tpcds'">
            TPC-DS
          </button>
          <button type="button" class="gl-pill-btn" :class="{ solid: queryFilter === 'fast2x' }" @click="queryFilter = 'fast2x'">
            {{ isZh ? '≥2× 更快' : '≥2× Faster' }}
          </button>
          <button type="button" class="gl-pill-btn" :class="{ solid: queryFilter === 'duck_wins' }" @click="queryFilter = 'duck_wins'">
            {{ isZh ? 'DuckDB 更快' : 'DuckDB Wins' }}
          </button>
          <button type="button" class="gl-pill-btn" :class="{ solid: queryFilter === 'oom_spill' }" @click="queryFilter = 'oom_spill'">
            {{ isZh ? '含 OOM / 落盘' : 'OOM / Spill' }}
          </button>
          <button
            v-if="hasBaseArm"
            type="button"
            class="gl-pill-btn"
            :class="{ solid: queryFilter === 'refactor' }"
            @click="queryFilter = 'refactor'"
          >
            {{ isZh ? '重构变动 ≥5%' : 'Refactor Δ ≥5%' }}
          </button>
        </div>

        <div class="gl-table-scroll">
          <table class="gl-table mono">
            <thead>
              <tr>
                <th class="sortable" @click="toggleSort('id')">{{ isZh ? '查询' : 'QUERY' }}{{ sortArrow('id') }}</th>
                <th class="num sortable" @click="toggleSort('goose_s')">
                  GOOSEDB ({{ currentRun.goose_revision }}){{ sortArrow('goose_s') }}
                </th>
                <th v-if="hasBaseArm" class="num sortable" @click="toggleSort('base_s')">
                  {{ currentRun.base_revision }} (A/B){{ sortArrow('base_s') }}
                </th>
                <th class="num sortable" @click="toggleSort('duck_s')">
                  DUCKDB {{ currentRun.duckdb_version }}{{ sortArrow('duck_s') }}
                </th>
                <th class="num sortable" @click="toggleSort('speedup')">{{ isZh ? '加速比' : 'SPEEDUP' }}{{ sortArrow('speedup') }}</th>
                <th class="num sortable" @click="toggleSort('rss')">PEAK RSS (G / D){{ sortArrow('rss') }}</th>
                <th class="num sortable" @click="toggleSort('spill')">SPILL (G / D){{ sortArrow('spill') }}</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="q in filteredQueries"
                :key="q.id"
                :class="{ 'row-oom': q.duck_status !== 'ok', 'row-pin': pinnedQueryId === q.id }"
              >
                <td class="col-id">
                  <span class="qid">{{ q.id }}</span>
                  <span class="qsuite">{{ q.suite.toUpperCase() }}</span>
                </td>
                <td class="num col-strong">{{ fmtSec(q.goose_s) }}</td>
                <td v-if="hasBaseArm" class="num">
                  <span>{{ fmtSec(q.base_s) }}</span>
                  <span
                    v-if="q.delta_vs_base_pct != null"
                    class="qdelta"
                    :class="q.delta_vs_base_pct <= -5 ? 'good' : q.delta_vs_base_pct >= 5 ? 'warn' : ''"
                  >
                    {{ fmtPct(q.delta_vs_base_pct) }}
                  </span>
                </td>
                <td class="num">
                  <span v-if="q.duck_status === 'ok'">{{ fmtSec(q.duck_s) }}</span>
                  <span v-else class="gl-badge err">OOM ({{ currentRun.memory_gib }}G)</span>
                </td>
                <td class="num">
                  <span v-if="q.duck_status !== 'ok'" class="gl-badge err">∞ · GOOSE OK</span>
                  <span
                    v-else
                    class="qspeed"
                    :class="(q.speedup_vs_duck ?? 1) >= 2 ? 'fast' : (q.speedup_vs_duck ?? 1) >= 1 ? 'win' : 'lose'"
                  >
                    {{ (q.speedup_vs_duck ?? 1).toFixed(2) }}×
                  </span>
                </td>
                <td class="num col-muted">
                  {{ q.goose_rss_gib != null ? q.goose_rss_gib.toFixed(1) : '—' }}G /
                  {{ q.duck_status === 'ok' && q.duck_rss_gib != null ? `${q.duck_rss_gib.toFixed(1)}G` : 'OOM' }}
                </td>
                <td class="num col-muted">
                  <span :class="(q.goose_spill_gib ?? 0) > 0 ? 'gl-text-amber' : ''">
                    {{ q.goose_spill_gib != null ? q.goose_spill_gib.toFixed(1) : '0.0' }}G
                  </span>
                  /
                  {{ q.duck_status === 'ok' && q.duck_spill_gib != null ? `${q.duck_spill_gib.toFixed(1)}G` : '—' }}
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>

      <!-- 04 // METHODOLOGY & RECESSED OLED REPRODUCE BAY (20% HARDWARE LAYER) -->
      <section class="gl-bm-section">
        <div class="gl-sec-head">
          <div>
            <div class="gl-sec-eyebrow">04 // {{ isZh ? '测试口径与复现终端' : 'METHODOLOGY & REPRODUCE BAY' }}</div>
            <h2 class="gl-h2">{{ isZh ? '硬件规范、冷启动协议与按需归档策略' : 'Hardware Protocol & Conditional m8gd Archive' }}</h2>
          </div>
        </div>

        <div class="gl-method-split">
          <!-- Left: 1px Swiss Specification Table -->
          <div class="gl-spec-col">
            <table class="gl-spec-tbl">
              <tbody>
                <tr>
                  <th>{{ isZh ? '实例规格' : 'Instance' }}</th>
                  <td class="mono">
                    {{ currentRun.hardware.cloud }} {{ currentRun.hardware.instance_type }} · {{ currentRun.hardware.vcpus }} vCPU
                    {{ currentRun.hardware.cpu }} · {{ currentRun.hardware.ram_gib }} GiB · {{ currentRun.hardware.storage }}
                  </td>
                </tr>
                <tr>
                  <th>{{ isZh ? '资源上限' : 'Limits' }}</th>
                  <td class="mono">--threads {{ currentRun.threads }} --memory-gib {{ currentRun.memory_gib }}</td>
                </tr>
                <tr>
                  <th>{{ isZh ? '冷读协议' : 'Cold Protocol' }}</th>
                  <td>{{ currentRun.cold_cache_protocol }}</td>
                </tr>
                <tr>
                  <th>{{ isZh ? '引擎版本' : 'Engines' }}</th>
                  <td class="mono">GooseDB {{ currentRun.goose_commit.slice(0, 12) }} vs DuckDB {{ currentRun.duckdb_version }}</td>
                </tr>
                <tr>
                  <th>{{ isZh ? '按需每日档位' : 'Daily Policy' }}</th>
                  <td class="mono">
                    <div v-for="t in triggerPolicy.tiers" :key="t.id">
                      <strong>{{ t.id }}</strong> · {{ t.instance_type }} (SF{{ t.scale_factor }}, {{ t.cadence }})
                    </div>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>

          <!-- Right: Canonical Oxide / TE Recessed OLED Hardware Bay (hw-bay) -->
          <div class="hw-bay">
            <div class="hw-bay-head">
              <span class="hw-bay-title">
                <span class="gl-led ok" />
                CH-03 // REPRODUCE &amp; ARCHIVE BAY
              </span>
              <div class="hw-bay-tabs">
                <button type="button" :class="{ active: activeBayTab === 'diff' }" @click="activeBayTab = 'diff'">DIFF GATE</button>
                <button type="button" :class="{ active: activeBayTab === 'import' }" @click="activeBayTab = 'import'">ARCHIVE</button>
                <button type="button" :class="{ active: activeBayTab === 'cold' }" @click="activeBayTab = 'cold'">COLD RUN</button>
              </div>
            </div>

            <pre class="hw-bay-body"><code>{{ activeBayText }}</code></pre>

            <div class="hw-bay-foot">
              <div class="hw-bay-telemetry">
                <span>CAP <strong>{{ currentRun.memory_gib }} GiB</strong></span>
                <span>MINCORE <strong>0 B</strong></span>
                <span>POLICY <strong>DIFF-GATED</strong></span>
              </div>
              <button type="button" class="hw-copy-btn" @click="copyBayCommand">
                {{ copiedBay ? (isZh ? '已复制 ✓' : 'COPIED ✓') : isZh ? '复制命令' : 'COPY CMD' }}
              </button>
            </div>
          </div>
        </div>
      </section>
    </main>
  </div>
</template>

<style scoped>
/* ============================================================================
   GeeseLabs Design System v1.0 — Benchmark Matrix Page
   70% Swiss Engineering Grid · 20% Hardware Terminal · 10% Brand Restraint
   Zero ad-hoc hex colors · Zero nested cards · ≥ 12px readable floor
   ============================================================================ */

.gl-bm-page {
  min-height: 100vh;
  background: var(--gl-bg);
  color: var(--gl-ink-1);
  font-family: var(--gl-font-sans);
  font-size: 15px;
  line-height: 1.6;
  padding-bottom: 72px;
  -webkit-font-smoothing: antialiased;
}

.mono {
  font-family: var(--gl-font-mono);
  font-variant-numeric: tabular-nums;
}

.gl-bm-container {
  max-width: 1180px;
  margin: 0 auto;
  padding: 0 28px;
}

/* Micro-LED & Badges */
.gl-led {
  width: 7px;
  height: 7px;
  border-radius: var(--gl-radius-pill);
  display: inline-block;
  flex-shrink: 0;
}

.gl-led.ok {
  background: var(--gl-led-ok);
  box-shadow: 0 0 6px var(--gl-led-ok);
}

.gl-led.warn {
  background: var(--gl-led-warn);
  box-shadow: 0 0 6px var(--gl-led-warn);
}

.gl-led.err {
  background: var(--gl-err);
}

.gl-badge {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 3px 9px;
  border-radius: var(--gl-radius-sm);
  font-family: var(--gl-font-mono);
  font-variant-numeric: tabular-nums;
  font-size: 12px;
  font-weight: 600;
  background: var(--gl-surface-subtle);
  color: var(--gl-ink-2);
  text-decoration: none;
  white-space: nowrap;
}

.gl-badge.accent {
  background: var(--gl-accent-soft);
  color: var(--gl-accent-text);
}

.gl-badge.err {
  background: var(--gl-err-soft);
  color: var(--gl-err);
}

.gl-badge.link {
  border: 1px solid var(--gl-rule);
  background: transparent;
  color: var(--gl-ink-1);
  transition: border-color 120ms var(--gl-ease-swiss), color 120ms var(--gl-ease-swiss);
}

.gl-badge.link:hover {
  border-color: var(--gl-accent);
  color: var(--gl-accent-text);
}

/* Swiss Pill Buttons */
.gl-pill-btn {
  height: 32px;
  padding: 0 13px;
  border-radius: var(--gl-radius-pill);
  border: 1px solid var(--gl-rule);
  background: transparent;
  color: var(--gl-ink-1);
  font-family: var(--gl-font-sans);
  font-size: 12.5px;
  font-weight: 600;
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  text-decoration: none;
  white-space: nowrap;
  transition: border-color 120ms var(--gl-ease-swiss), background-color 120ms var(--gl-ease-swiss), color 120ms var(--gl-ease-swiss);
}

.gl-pill-btn:hover {
  border-color: var(--gl-ink-1);
}

.gl-pill-btn.solid {
  background: var(--gl-ink-1);
  border-color: var(--gl-ink-1);
  color: var(--gl-bg);
}

.gl-pill-btn:focus-visible,
.gl-bm-hw-cell:focus-visible,
.gl-tabs button:focus-visible,
.gl-seg button:focus-visible,
.hw-bay-tabs button:focus-visible,
.hw-copy-btn:focus-visible {
  outline: 2px solid var(--gl-accent);
  outline-offset: 2px;
}

/* ============================================================================
   HERO (00)
   ============================================================================ */
.gl-bm-hero {
  border-bottom: 1px solid var(--gl-rule);
  padding: 28px 0 0;
}

.gl-bm-topbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding-bottom: 20px;
  border-bottom: 1px solid var(--gl-rule);
}

.gl-bm-brand {
  display: inline-flex;
  align-items: center;
  gap: 10px;
  color: var(--gl-ink-1);
}

.gl-bm-unit {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  padding-left: 10px;
  border-left: 1px solid var(--gl-rule);
  font-family: var(--gl-font-mono);
  font-size: 12px;
  font-weight: 600;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--gl-ink-2);
}

.gl-bm-hero-grid {
  display: grid;
  grid-template-columns: minmax(0, 1fr) auto;
  align-items: end;
  gap: 24px;
  padding: 32px 0 28px;
}

.gl-bm-h1 {
  margin: 0 0 12px;
  font-size: clamp(32px, 5vw, 54px);
  font-weight: 700;
  letter-spacing: -0.04em;
  line-height: 1.04;
  color: var(--gl-ink-1);
}

.gl-bm-lead {
  margin: 0;
  max-width: 720px;
  font-size: 15.5px;
  line-height: 1.62;
  color: var(--gl-ink-2);
}

.gl-bm-hero-stamps {
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  align-items: center;
  padding-bottom: 4px;
}

.gl-stamp {
  display: inline-block;
  font-family: var(--gl-font-mono);
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 0.06em;
  padding: 4px 10px;
  border: 2px solid var(--gl-ink-1);
  background: var(--gl-surface);
  color: var(--gl-ink-1);
  box-shadow: 2px 2px 0 var(--gl-ink-1);
  transform: rotate(-2.5deg);
}

.gl-stamp.accent {
  background: var(--gl-accent);
  color: var(--gl-oled-ink);
  border-color: var(--gl-ink-1);
  transform: rotate(2deg);
}

/* Hardware & Scale Hairline Strip */
.gl-bm-hw-strip {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
  border-top: 1px solid var(--gl-rule);
}

.gl-bm-hw-cell {
  position: relative;
  text-align: left;
  padding: 16px 20px 18px;
  background: transparent;
  border: 0;
  border-right: 1px solid var(--gl-rule);
  color: var(--gl-ink-1);
  cursor: pointer;
  transition: background-color 120ms var(--gl-ease-swiss);
}

.gl-bm-hw-cell:last-child {
  border-right: 0;
}

.gl-bm-hw-cell:hover:not(.is-slot) {
  background: var(--gl-surface-subtle);
}

.gl-bm-hw-cell.active {
  background: var(--gl-surface);
}

/* 2px Brand Orange laser accent strictly on active hardware seam */
.gl-bm-hw-cell.active::before {
  content: '';
  position: absolute;
  top: -1px;
  left: 0;
  right: 0;
  height: 2px;
  background: var(--gl-brand-orange);
}

.gl-bm-hw-cell.is-slot {
  opacity: 0.65;
  cursor: default;
}

.gl-hw-top {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 6px;
}

.gl-hw-scale {
  font-family: var(--gl-font-mono);
  font-size: 12px;
  font-weight: 700;
  color: var(--gl-accent-text);
  letter-spacing: 0.04em;
}

.gl-hw-scale.muted {
  color: var(--gl-ink-3);
}

.gl-hw-ratio {
  font-size: 16px;
  font-weight: 700;
  color: var(--gl-ink-1);
}

.gl-hw-tag {
  font-size: 11px;
  color: var(--gl-ink-3);
  letter-spacing: 0.06em;
}

.gl-hw-name {
  font-size: 15px;
  font-weight: 700;
  letter-spacing: -0.02em;
  margin-bottom: 2px;
}

.gl-hw-spec {
  font-size: 12px;
  color: var(--gl-ink-2);
}

/* ============================================================================
   MAIN SECTIONS (1px Architectural Horizontal Dividers — Zero Nested Cards)
   ============================================================================ */
.gl-bm-main {
  display: flex;
  flex-direction: column;
}

.gl-bm-section {
  padding: 36px 0;
  border-bottom: 1px solid var(--gl-rule);
}

.gl-bm-section:last-child {
  border-bottom: 0;
}

.gl-bm-meta-sec {
  padding-top: 24px;
}

.gl-bm-meta-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 20px;
}

.gl-bm-meta-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.gl-bm-run-picker {
  display: inline-flex;
  align-items: center;
  gap: 10px;
}

.gl-silkscreen {
  font-family: var(--gl-font-mono);
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--gl-ink-3);
}

/* 4-Column Swiss Metric Strip */
.gl-kpi-strip {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  border-top: 1px solid var(--gl-rule);
  border-bottom: 1px solid var(--gl-rule);
}

.gl-kpi-cell {
  padding: 20px 20px 18px;
  border-right: 1px solid var(--gl-rule);
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.gl-kpi-cell:first-child {
  padding-left: 0;
}

.gl-kpi-cell:last-child {
  border-right: 0;
  padding-right: 0;
}

.gl-kpi-label {
  font-family: var(--gl-font-mono);
  font-size: 11.5px;
  font-weight: 700;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--gl-ink-3);
}

.gl-kpi-val {
  font-size: 30px;
  font-weight: 700;
  letter-spacing: -0.03em;
  line-height: 1.08;
  color: var(--gl-ink-1);
}

.gl-kpi-val.accent {
  color: var(--gl-accent-text);
}

.gl-kpi-unit {
  font-size: 16px;
  font-weight: 500;
  color: var(--gl-ink-2);
}

.gl-kpi-sub {
  font-size: 12.5px;
  color: var(--gl-ink-2);
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
}

.gl-text-teal {
  color: var(--gl-teal);
  font-weight: 600;
}

.gl-text-amber {
  color: var(--gl-amber);
  font-weight: 600;
}

/* Section Headers & Controls */
.gl-sec-head {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: flex-end;
  gap: 16px;
  margin-bottom: 22px;
}

.gl-sec-eyebrow {
  font-family: var(--gl-font-mono);
  font-size: 12px;
  font-weight: 700;
  letter-spacing: 0.07em;
  text-transform: uppercase;
  color: var(--gl-accent-text);
  margin-bottom: 4px;
}

.gl-h2 {
  margin: 0;
  padding: 0;
  border: 0;
  font-size: clamp(20px, 2.4vw, 26px);
  font-weight: 700;
  letter-spacing: -0.03em;
  line-height: 1.18;
  color: var(--gl-ink-1);
}

.gl-sec-controls {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 12px;
}

/* Underline Tabs (Primary View Switch — 2px bottom accent rule) */
.gl-tabs {
  display: inline-flex;
  align-items: center;
  gap: 16px;
  border-bottom: 1px solid var(--gl-rule);
}

.gl-tabs button {
  position: relative;
  border: 0;
  background: transparent;
  padding: 6px 2px 8px;
  font-family: var(--gl-font-mono);
  font-size: 12.5px;
  font-weight: 600;
  color: var(--gl-ink-2);
  cursor: pointer;
  transition: color 120ms var(--gl-ease-swiss);
}

.gl-tabs button:hover {
  color: var(--gl-ink-1);
}

.gl-tabs button.active {
  color: var(--gl-ink-1);
  font-weight: 700;
}

.gl-tabs button.active::after {
  content: '';
  position: absolute;
  left: 0;
  right: 0;
  bottom: -1px;
  height: 2px;
  background: var(--gl-accent);
}

/* Segmented Control (Swiss Mini) */
.gl-seg {
  display: inline-flex;
  background: var(--gl-surface-subtle);
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-sm);
  padding: 2px;
  gap: 2px;
}

.gl-seg button {
  height: 28px;
  padding: 0 10px;
  border: 0;
  border-radius: 3px;
  background: transparent;
  color: var(--gl-ink-2);
  font-family: var(--gl-font-mono);
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
  white-space: nowrap;
  transition: background-color 120ms var(--gl-ease-swiss), color 120ms var(--gl-ease-swiss);
}

.gl-seg button:hover {
  color: var(--gl-ink-1);
}

.gl-seg button.active {
  background: var(--gl-surface);
  color: var(--gl-ink-1);
  box-shadow: inset 0 0 0 1px var(--gl-rule);
}

/* ============================================================================
   01 // LEADERBOARD BARS (TINTED OUTLINE DEFAULT / MATTE MINERAL TOGGLE)
   ============================================================================ */
.gl-lb-list {
  display: flex;
  flex-direction: column;
  border-top: 1px solid var(--gl-rule);
}

.gl-lb-row {
  display: grid;
  grid-template-columns: minmax(210px, 260px) minmax(0, 1fr) minmax(165px, 210px);
  align-items: center;
  gap: 18px;
  padding: 14px 0;
  border-bottom: 1px solid var(--gl-rule);
}

.gl-lb-name {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  font-size: 13.5px;
  font-weight: 700;
  color: var(--gl-ink-1);
}

.gl-lb-name .primary {
  color: var(--gl-accent-text);
}

.gl-lb-sub {
  font-size: 12.5px;
  color: var(--gl-ink-2);
  margin-top: 2px;
}

.gl-lb-track {
  height: 28px;
  display: flex;
  align-items: center;
  background: var(--gl-surface-subtle);
  border-radius: var(--gl-radius-sm);
  padding: 3px;
}

.gl-lb-bar {
  height: 100%;
  border-radius: 3px;
  transition: width 480ms var(--gl-ease-swiss);
}

/* Default: Low-glare Tinted Outline (12-14% soft fill + 1.5px mineral stroke) */
.gl-lb-bar.tone-s1 {
  background: var(--gl-accent-soft);
  border: 1.5px solid var(--gl-viz-1);
}

.gl-lb-bar.tone-s2 {
  background: var(--gl-viz-2-soft);
  border: 1.5px solid var(--gl-viz-2);
}

.gl-lb-bar.tone-s3 {
  background: var(--gl-teal-soft);
  border: 1.5px solid var(--gl-viz-3);
}

.gl-lb-bar.tone-s4 {
  background: var(--gl-amber-soft);
  border: 1.5px solid var(--gl-viz-4);
}

/* Alternate: Matte Mineral */
.is-matte .gl-lb-bar.tone-s1 {
  background: var(--gl-viz-1);
  opacity: 0.86;
}

.is-matte .gl-lb-bar.tone-s2 {
  background: var(--gl-viz-2);
  opacity: 0.72;
}

.is-matte .gl-lb-bar.tone-s3 {
  background: var(--gl-viz-3);
  opacity: 0.84;
}

.is-matte .gl-lb-bar.tone-s4 {
  background: var(--gl-viz-4);
  opacity: 0.86;
}

.gl-lb-val {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: 8px;
}

.gl-lb-num {
  font-size: 14px;
  font-weight: 700;
  color: var(--gl-ink-1);
}

/* ============================================================================
   02 // SPEEDUP SKYLINE + COMPACT OLED TELEMETRY STRIP
   ============================================================================ */
.gl-sky-legend {
  display: flex;
  flex-wrap: wrap;
  gap: 14px;
  font-size: 12px;
  color: var(--gl-ink-2);
}

.gl-lg {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 2px;
  margin-right: 6px;
  vertical-align: -1px;
}

.gl-lg.lg-s1 {
  background: var(--gl-accent-soft);
  border: 1.5px solid var(--gl-viz-1);
}

.gl-lg.lg-s3 {
  background: var(--gl-teal-soft);
  border: 1.5px solid var(--gl-viz-3);
}

.gl-lg.lg-s2 {
  background: var(--gl-viz-2-soft);
  border: 1.5px solid var(--gl-viz-2);
}

.gl-lg.lg-err {
  background: var(--gl-err-soft);
  border: 1.5px solid var(--gl-err);
}

.is-matte .gl-lg.lg-s1 { background: var(--gl-viz-1); }
.is-matte .gl-lg.lg-s3 { background: var(--gl-viz-3); }
.is-matte .gl-lg.lg-s2 { background: var(--gl-viz-2); }
.is-matte .gl-lg.lg-err { background: var(--gl-err); }

/* Recessed OLED Strip (20% Hardware Layer) */
.gl-oled-strip {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px 20px;
  padding: 10px 14px;
  background: var(--gl-oled-bg);
  color: var(--gl-oled-ink);
  border: 1px solid var(--gl-oled-rule);
  border-radius: var(--gl-radius-md);
  margin-bottom: 14px;
  font-size: 12px;
}

.gl-oled-ch {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  font-weight: 700;
  letter-spacing: 0.04em;
}

.gl-oled-suite {
  padding: 1px 6px;
  border-radius: 3px;
  background: var(--gl-oled-deck);
  border: 1px solid var(--gl-oled-rule);
  color: var(--gl-oled-muted);
  font-size: 11px;
}

.gl-oled-metrics {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 14px;
}

.gl-oled-metrics em {
  font-style: normal;
  color: var(--gl-oled-muted);
  margin-right: 5px;
  font-size: 11px;
  letter-spacing: 0.05em;
}

.gl-oled-metrics strong {
  font-weight: 700;
  color: var(--gl-oled-ink);
}

.gl-oled-metrics strong.is-accent {
  color: var(--gl-viz-1);
}

.gl-oled-metrics strong.is-err {
  color: var(--gl-led-err);
}

.gl-sky-frame {
  width: 100%;
  background: var(--gl-surface);
  border-top: 1px solid var(--gl-rule);
  border-bottom: 1px solid var(--gl-rule);
  padding: 8px 0;
}

.gl-sky-svg {
  width: 100%;
  height: 186px;
  display: block;
}

.gl-svg-axis {
  stroke: var(--gl-rule-strong);
  stroke-width: 1;
}

.gl-svg-grid {
  stroke: var(--gl-rule);
  stroke-width: 1;
}

.gl-svg-ylabel {
  fill: var(--gl-ink-3);
  font-family: var(--gl-font-mono);
  font-size: 10.5px;
}

.gl-sky-bar {
  cursor: pointer;
  stroke-width: 1.2;
  transition: opacity 100ms var(--gl-ease-swiss), stroke-width 100ms var(--gl-ease-swiss);
}

.gl-sky-svg.has-hover .gl-sky-bar {
  opacity: 0.36;
}

.gl-sky-svg.has-hover .gl-sky-bar.active,
.gl-sky-bar:hover {
  opacity: 1 !important;
  stroke-width: 1.8;
}

/* Default Tinted Outline fills */
.bar-fast {
  fill: var(--gl-accent-soft);
  stroke: var(--gl-viz-1);
}

.bar-win {
  fill: var(--gl-teal-soft);
  stroke: var(--gl-viz-3);
}

.bar-duck {
  fill: var(--gl-viz-2-soft);
  stroke: var(--gl-viz-2);
}

.bar-oom {
  fill: var(--gl-err-soft);
  stroke: var(--gl-err);
}

/* Matte Mineral fills */
.is-matte .bar-fast {
  fill: var(--gl-viz-1);
  stroke: var(--gl-viz-1);
  fill-opacity: 0.84;
}

.is-matte .bar-win {
  fill: var(--gl-viz-3);
  stroke: var(--gl-viz-3);
  fill-opacity: 0.8;
}

.is-matte .bar-duck {
  fill: var(--gl-viz-2);
  stroke: var(--gl-viz-2);
  fill-opacity: 0.68;
}

.is-matte .bar-oom {
  fill: var(--gl-err);
  stroke: var(--gl-err);
  fill-opacity: 0.82;
}

/* ============================================================================
   03 // SWISS ARCHITECTURAL MATRIX TABLE
   ============================================================================ */
.gl-input {
  height: 32px;
  min-width: 220px;
  padding: 0 11px;
  border: 1px solid var(--gl-rule);
  border-radius: var(--gl-radius-sm);
  background: var(--gl-surface-subtle);
  color: var(--gl-ink-1);
  font-size: 12.5px;
  transition: border-color 120ms var(--gl-ease-swiss), background-color 120ms var(--gl-ease-swiss);
}

.gl-input:focus {
  outline: none;
  border-color: var(--gl-ink-1);
  background: var(--gl-surface);
}

.gl-filter-row {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 18px;
}

.gl-table-scroll {
  overflow-x: auto;
  max-width: 100%;
}

.gl-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12.5px;
  margin: 0;
}

.gl-table thead th {
  position: sticky;
  top: 0;
  background: var(--gl-bg);
  color: var(--gl-ink-2);
  font-size: 11.5px;
  font-weight: 700;
  letter-spacing: 0.05em;
  text-transform: uppercase;
  text-align: left;
  padding: 10px 12px;
  border-bottom: 1.5px solid var(--gl-rule-strong);
  white-space: nowrap;
}

.gl-table td {
  padding: 9px 12px;
  border-bottom: 1px solid var(--gl-rule);
  color: var(--gl-ink-2);
  white-space: nowrap;
}

.gl-table th.num,
.gl-table td.num {
  text-align: right;
}

.gl-table th.sortable {
  cursor: pointer;
  user-select: none;
  transition: color 120ms var(--gl-ease-swiss);
}

.gl-table th.sortable:hover {
  color: var(--gl-accent-text);
}

.gl-table tbody tr {
  transition: background-color 90ms var(--gl-ease-swiss);
}

.gl-table tbody tr:hover {
  background: var(--gl-surface-subtle);
}

.gl-table tbody tr.row-oom {
  background: var(--gl-err-soft);
}

.gl-table tbody tr.row-oom td:first-child {
  box-shadow: inset 2px 0 0 var(--gl-err);
}

.gl-table tbody tr.row-pin td:first-child {
  box-shadow: inset 2px 0 0 var(--gl-accent);
}

.col-id {
  display: flex;
  align-items: center;
  gap: 8px;
}

.qid {
  font-weight: 700;
  color: var(--gl-ink-1);
}

.qsuite {
  font-size: 11px;
  padding: 1px 6px;
  border-radius: 3px;
  background: var(--gl-surface-subtle);
  color: var(--gl-ink-3);
  letter-spacing: 0.04em;
}

.col-strong {
  font-weight: 700;
  color: var(--gl-ink-1);
}

.col-muted {
  color: var(--gl-ink-2);
}

.qdelta {
  margin-left: 6px;
  font-size: 12px;
  color: var(--gl-ink-3);
}

.qdelta.good {
  color: var(--gl-teal);
  font-weight: 600;
}

.qdelta.warn {
  color: var(--gl-amber);
  font-weight: 600;
}

.qspeed {
  font-weight: 700;
  padding: 2px 7px;
  border-radius: var(--gl-radius-sm);
}

.qspeed.fast {
  background: var(--gl-accent-soft);
  color: var(--gl-accent-text);
}

.qspeed.win {
  color: var(--gl-teal);
}

.qspeed.lose {
  color: var(--gl-ink-2);
}

/* ============================================================================
   04 // METHODOLOGY & RECESSED OLED HARDWARE BAY (hw-bay)
   ============================================================================ */
.gl-method-split {
  display: grid;
  grid-template-columns: minmax(0, 1.05fr) minmax(0, 0.95fr);
  gap: 28px;
  align-items: start;
}

.gl-spec-tbl {
  width: 100%;
  border-collapse: collapse;
  font-size: 13px;
}

.gl-spec-tbl th,
.gl-spec-tbl td {
  padding: 10px 12px 10px 0;
  border-bottom: 1px solid var(--gl-rule);
  vertical-align: top;
  text-align: left;
}

.gl-spec-tbl tr:first-child th,
.gl-spec-tbl tr:first-child td {
  border-top: 1px solid var(--gl-rule);
}

.gl-spec-tbl th {
  width: 128px;
  font-family: var(--gl-font-mono);
  font-size: 11.5px;
  font-weight: 700;
  letter-spacing: 0.05em;
  text-transform: uppercase;
  color: var(--gl-ink-3);
}

.gl-spec-tbl td {
  color: var(--gl-ink-2);
  line-height: 1.55;
}

/* Canonical Oxide / TE Recessed OLED Terminal Bay */
.hw-bay {
  background: var(--gl-oled-bg);
  color: var(--gl-oled-ink);
  border: 1px solid var(--gl-oled-rule);
  border-radius: var(--gl-radius-md);
  overflow: hidden;
  font-family: var(--gl-font-mono);
  font-variant-numeric: tabular-nums;
}

.hw-bay-head {
  padding: 8px 14px;
  background: var(--gl-oled-deck);
  border-bottom: 1px solid var(--gl-oled-rule);
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}

.hw-bay-title {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  font-size: 11.5px;
  font-weight: 700;
  letter-spacing: 0.06em;
  color: var(--gl-oled-muted);
}

.hw-bay-tabs {
  display: inline-flex;
  gap: 4px;
}

.hw-bay-tabs button {
  height: 24px;
  padding: 0 8px;
  border: 1px solid var(--gl-oled-rule);
  border-radius: 3px;
  background: transparent;
  color: var(--gl-oled-muted);
  font-family: var(--gl-font-mono);
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 0.04em;
  cursor: pointer;
  transition: border-color 120ms var(--gl-ease-swiss), color 120ms var(--gl-ease-swiss), background-color 120ms var(--gl-ease-swiss);
}

.hw-bay-tabs button:hover {
  color: var(--gl-oled-ink);
}

.hw-bay-tabs button.active {
  background: var(--gl-accent);
  border-color: var(--gl-accent);
  color: var(--gl-oled-ink);
}

.hw-bay-body {
  margin: 0;
  padding: 16px;
  font-family: var(--gl-font-mono);
  font-size: 12.5px;
  line-height: 1.65;
  color: var(--gl-oled-ink);
  overflow-x: auto;
  white-space: pre-wrap;
  word-break: break-word;
}

.hw-bay-foot {
  padding: 9px 14px;
  background: var(--gl-oled-foot);
  border-top: 1px solid var(--gl-oled-rule);
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
}

.hw-bay-telemetry {
  display: flex;
  flex-wrap: wrap;
  gap: 14px;
  font-size: 11.5px;
  color: var(--gl-oled-muted);
}

.hw-bay-telemetry strong {
  color: var(--gl-oled-ink);
  margin-left: 4px;
}

.hw-copy-btn {
  height: 26px;
  padding: 0 10px;
  border-radius: 3px;
  border: 1px solid var(--gl-oled-rule);
  background: var(--gl-oled-deck);
  color: var(--gl-oled-ink);
  font-family: var(--gl-font-mono);
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 0.05em;
  cursor: pointer;
  transition: border-color 120ms var(--gl-ease-swiss);
}

.hw-copy-btn:hover {
  border-color: var(--gl-accent);
}

/* ============================================================================
   RESPONSIVE & REDUCED MOTION
   ============================================================================ */
@media (max-width: 960px) {
  .gl-kpi-strip {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .gl-kpi-cell:nth-child(2n) {
    border-right: 0;
    padding-right: 0;
  }
  .gl-kpi-cell:nth-child(odd) {
    padding-left: 0;
  }
  .gl-kpi-cell:nth-child(n + 3) {
    border-top: 1px solid var(--gl-rule);
  }
  .gl-method-split {
    grid-template-columns: 1fr;
  }
}

@media (max-width: 760px) {
  .gl-bm-container {
    padding: 0 16px;
  }
  .gl-bm-hero-grid {
    grid-template-columns: 1fr;
    gap: 16px;
  }
  .gl-bm-hw-cell {
    border-right: 0;
    border-bottom: 1px solid var(--gl-rule);
  }
  .gl-bm-hw-cell:last-child {
    border-bottom: 0;
  }
  .gl-lb-row {
    grid-template-columns: 1fr;
    gap: 8px;
  }
  .gl-lb-val {
    justify-content: flex-start;
  }
  .gl-input {
    width: 100%;
    min-width: 0;
  }
}

@media (max-width: 520px) {
  .gl-bm-hero-stamps {
    display: none;
  }
  .gl-kpi-strip {
    grid-template-columns: 1fr;
  }
  .gl-kpi-cell {
    border-right: 0;
    padding: 14px 0;
  }
  .gl-kpi-cell + .gl-kpi-cell {
    border-top: 1px solid var(--gl-rule);
  }
}

@media (prefers-reduced-motion: reduce) {
  .gl-lb-bar,
  .gl-sky-bar,
  .gl-pill-btn,
  .gl-bm-hw-cell,
  .gl-seg button,
  .gl-tabs button,
  .gl-table tbody tr {
    transition-duration: 0.01ms !important;
  }
}
</style>
