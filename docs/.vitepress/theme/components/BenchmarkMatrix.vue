<!--
  Copyright 2026 GooseDB Developers
  Licensed under the Apache License, Version 2.0
-->
<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { allMatrixRuns, triggerPolicy, type MatrixQueryRow, type MatrixRun, type MatrixSuiteSummary } from '../matrixData'

const props = withDefaults(defineProps<{ lang?: 'en' | 'zh' }>(), { lang: 'en' })
const isZh = computed(() => props.lang === 'zh')

const selectedRunId = ref(allMatrixRuns[0]?.run_id ?? '')
const selectedSuite = ref<'all' | 'tpch' | 'tpcds'>('all')
const selectedMetric = ref<'time' | 'geomean' | 'rss' | 'spill'>('time')
const queryFilter = ref<'all' | 'tpch' | 'tpcds' | 'fast2x' | 'duck_wins' | 'oom_spill' | 'refactor'>('all')
const searchText = ref('')
const sortKey = ref<'id' | 'goose_s' | 'base_s' | 'duck_s' | 'speedup' | 'rss' | 'spill'>('id')
const sortAsc = ref(true)
const hoveredQueryId = ref<string | null>(null)
const pinnedQueryId = ref<string | null>(null)
const showMethodology = ref(false)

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

// Machine/Scale groups for ClickBench-style quick switching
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

// Leaderboard bars (ClickBench-style horizontal bar race)
interface EngineBar {
  id: string
  name: string
  sub: string
  value: number
  display: string
  badge: string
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
      isPrimary: true,
    })
    raw.push({
      id: 'duck',
      name: `DuckDB ${r.duckdb_version}`,
      sub: isZh.value ? '基准线 (1.000×)' : 'Reference baseline (1.000×)',
      value: 1.0,
      display: '1.000×',
      badge: '1.00×',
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
            ? `全场最高单查询峰值内存`
            : 'Highest single-query peak RSS',
      value: s.duck_max_rss_gib,
      display: `${s.duck_max_rss_gib.toFixed(1)} GiB`,
      badge: s.duck_failed.length > 0 ? 'OOM' : '1.00×',
      isPrimary: false,
      hasOom: s.duck_failed.length > 0,
      oomList: s.duck_failed,
    })
  } else {
    const spillSaved = s.duck_total_spill_gib > 0 ? (1 - s.goose_total_spill_gib / s.duck_total_spill_gib) * 100 : 0
    raw.push({
      id: 'goose',
      name: `GooseDB ${r.goose_revision}`,
      sub: isZh.value ? '全套累计磁盘落盘量' : 'Total disk spill across suite',
      value: s.goose_total_spill_gib,
      display: `${s.goose_total_spill_gib.toFixed(1)} GiB`,
      badge: s.duck_total_spill_gib > 0 ? `-${spillSaved.toFixed(0)}% spill` : '0 GiB',
      isPrimary: true,
    })
    raw.push({
      id: 'duck',
      name: `DuckDB ${r.duckdb_version}`,
      sub: isZh.value ? '全套累计磁盘落盘量' : 'Total disk spill across suite',
      value: s.duck_total_spill_gib,
      display: `${s.duck_total_spill_gib.toFixed(1)} GiB`,
      badge: s.duck_failed.length > 0 ? `+ ${s.duck_failed.join(', ')} OOM` : `${s.duck_total_spill_gib.toFixed(1)} GiB`,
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

// Skyline chart: all queries in current suite
const skylineQueries = computed(() => {
  const qs = currentRun.value.queries
  if (selectedSuite.value === 'all') return qs
  return qs.filter((q) => q.suite === selectedSuite.value)
})

// Log2 scale mapping: -1 (0.5x) .. +4.5 (~22x+), clamped nicely
const SKY_H = 156
const SKY_BASE_Y = 114
function skylineBarGeom(q: MatrixQueryRow) {
  if (q.duck_status !== 'ok') {
    return { y: 12, h: SKY_BASE_Y - 12, cls: 'bar-oom' }
  }
  const sp = q.speedup_vs_duck ?? 1.0
  const log2 = Math.log2(Math.max(0.4, Math.min(48, sp)))
  if (log2 >= 0) {
    const h = Math.max(3, (log2 / 5.5) * (SKY_BASE_Y - 14))
    return { y: SKY_BASE_Y - h, h, cls: sp >= 2.0 ? 'bar-fast' : 'bar-win' }
  }
  const h = Math.max(3, (-log2 / 1.4) * (SKY_H - SKY_BASE_Y - 12))
  return { y: SKY_BASE_Y, h, cls: 'bar-duck' }
}

const inspectedQuery = computed<MatrixQueryRow | null>(() => {
  const targetId = hoveredQueryId.value ?? pinnedQueryId.value
  if (targetId) {
    return skylineQueries.value.find((q) => q.id === targetId) ?? null
  }
  // Default highlight: biggest GooseDB win or DuckDB OOM query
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
  <div class="gm-page">
    <!-- Hero Strip with GooseDB Engineering Grid -->
    <header class="gm-hero bg-engineering-grid">
      <div class="gm-container">
        <div class="gm-hero-top">
          <div class="gm-eyebrow">
            <span class="gm-dot" />
            <span>{{ isZh ? '云上冷读基准矩阵 · PARQUET ZSTD · 逐行结果校验' : 'CLOUD BENCHMARK MATRIX · COLD PARQUET · EXACT PARITY' }}</span>
          </div>
          <a class="gm-back-link" :href="isZh ? '/zh/benchmarks/' : '/benchmarks/'">
            {{ isZh ? '← 返回 SF100 详细报告' : '← SF100 narrative report' }}
          </a>
        </div>

        <h1 class="gm-title font-display">
          {{ isZh ? 'GooseDB 性能基准矩阵' : 'GooseDB Benchmark Matrix' }}
        </h1>
        <p class="gm-lead">
          {{
            isZh
              ? '严格同硬件冷启动（drop_caches + mincore==0）、逐题结果对拍、可追溯 Git SHA 与内存/落盘全指标。切换机型与数据规模，实时探索全部 121 条 TPC-H 与 TPC-DS 查询。'
              : 'Apples-to-apples cold-cache Parquet runs (drop_caches + mincore==0) with row-exact parity, peak RSS, and spill accounting across all 121 TPC-H & TPC-DS queries.'
          }}
        </p>

        <!-- ClickBench-style Machine & Scale Selector Cards -->
        <div class="gm-machine-strip" role="tablist" :aria-label="isZh ? '选择硬件与规模' : 'Select hardware and scale'">
          <button
            v-for="grp in scaleGroups"
            :key="grp.groupLabel"
            type="button"
            role="tab"
            class="gm-machine-card"
            :class="{ active: currentRun.scale_factor === grp.latest.scale_factor && currentRun.hardware.instance_type === grp.latest.hardware.instance_type }"
            :aria-selected="currentRun.scale_factor === grp.latest.scale_factor && currentRun.hardware.instance_type === grp.latest.hardware.instance_type"
            @click="selectRun(grp.latest.run_id)"
          >
            <div class="gm-mc-head">
              <span class="gm-mc-scale">SF{{ grp.latest.scale_factor }}</span>
              <span class="gm-mc-speedup">{{ grp.latest.summary.all.speedup_vs_duck.toFixed(2) }}×</span>
            </div>
            <div class="gm-mc-hw">{{ grp.latest.hardware.cloud }} {{ grp.latest.hardware.instance_type }}</div>
            <div class="gm-mc-spec">
              {{ grp.latest.hardware.vcpus }}c {{ grp.latest.hardware.cpu.split(' ')[0] }} · {{ grp.latest.hardware.ram_gib }} GiB · {{ grp.runs.length }} {{ isZh ? '次归档' : grp.runs.length === 1 ? 'run' : 'runs' }}
            </div>
          </button>

          <div class="gm-machine-card gm-machine-slot" aria-disabled="true">
            <div class="gm-mc-head">
              <span class="gm-mc-scale gm-mc-scale-muted">SF100 · DAILY</span>
              <span class="gm-mc-tag">{{ isZh ? '按需触发' : 'DIFF-GATED' }}</span>
            </div>
            <div class="gm-mc-hw">AWS m8gd.4xlarge</div>
            <div class="gm-mc-spec">
              {{ isZh ? '16c · 64 GiB · 仅性能相关 crate 改动时自动归档' : '16c · 64 GiB · Runs only on perf-crate diffs' }}
            </div>
          </div>
        </div>
      </div>
    </header>

    <main class="gm-container gm-main">
      <!-- Active Run Metadata Ribbon + History Picker -->
      <section class="gm-ribbon">
        <div class="gm-ribbon-left">
          <span class="gm-pill gm-pill-accent">SF{{ currentRun.scale_factor }}</span>
          <span class="gm-pill">{{ currentRun.hardware.cloud }} {{ currentRun.hardware.instance_type }}</span>
          <span class="gm-pill">{{ currentRun.threads }}T / {{ currentRun.memory_gib }} GiB cap</span>
          <a
            class="gm-pill gm-pill-link"
            :href="`https://github.com/GeeseLabs/GooseDB/commit/${currentRun.goose_commit}`"
            target="_blank"
            rel="noopener"
          >
            GooseDB @ {{ currentRun.goose_revision }} ↗
          </a>
          <span class="gm-pill">DuckDB {{ currentRun.duckdb_version }}</span>
          <span class="gm-pill">{{ currentRun.date }}</span>
        </div>

        <div v-if="currentGroupRuns.length > 1" class="gm-ribbon-runs">
          <span class="gm-ribbon-label">{{ isZh ? '历史版本：' : 'Run:' }}</span>
          <button
            v-for="r in currentGroupRuns"
            :key="r.run_id"
            type="button"
            class="gm-run-chip"
            :class="{ active: r.run_id === currentRun.run_id }"
            @click="selectRun(r.run_id)"
          >
            {{ r.goose_revision }} · {{ r.date.slice(5) }}
          </button>
        </div>
      </section>

      <!-- 4 High-Contrast KPI Cards -->
      <section class="gm-kpis">
        <article class="gm-kpi gm-kpi-accent">
          <div class="gm-kpi-label">{{ isZh ? '整体加速比 vs DuckDB' : 'OVERALL SPEEDUP VS DUCKDB' }}</div>
          <div class="gm-kpi-val">{{ activeSummary.speedup_vs_duck.toFixed(2) }}×</div>
          <div class="gm-kpi-sub">
            {{ activeSummary.goose_total_common_s.toFixed(1) }}s vs {{ activeSummary.duck_total_common_s.toFixed(1) }}s
            · {{ isZh ? '几何平均' : 'geomean' }} {{ (1 / Math.max(0.001, activeSummary.geomean_goose_over_duck)).toFixed(2) }}×
          </div>
        </article>

        <article class="gm-kpi">
          <div class="gm-kpi-label">{{ isZh ? '胜场与完成率' : 'QUERY WINS & RELIABILITY' }}</div>
          <div class="gm-kpi-val">
            {{ activeSummary.goose_wins }}<span class="gm-kpi-denom">/{{ activeSummary.total_queries }}</span>
          </div>
          <div class="gm-kpi-sub">
            <span v-if="activeSummary.duck_failed.length > 0" class="gm-badge-oom">
              DuckDB OOM: {{ activeSummary.duck_failed.join(', ') }}
            </span>
            <span v-else>
              {{ isZh ? `GooseDB 胜 ${activeSummary.goose_wins} · DuckDB 胜 ${activeSummary.duck_wins}` : `GooseDB ${activeSummary.goose_wins} · DuckDB ${activeSummary.duck_wins}` }}
            </span>
          </div>
        </article>

        <article class="gm-kpi">
          <div class="gm-kpi-label">{{ isZh ? '全场峰值内存 (Peak RSS)' : 'PEAK MEMORY (RSS)' }}</div>
          <div class="gm-kpi-val">
            {{ activeSummary.goose_max_rss_gib.toFixed(1) }}<span class="gm-kpi-unit"> GiB</span>
          </div>
          <div class="gm-kpi-sub">
            vs DuckDB {{ activeSummary.duck_max_rss_gib.toFixed(1) }} GiB
            <span v-if="activeSummary.duck_max_rss_gib > 0" class="gm-delta-good">
              (-{{ ((1 - activeSummary.goose_max_rss_gib / activeSummary.duck_max_rss_gib) * 100).toFixed(0) }}%)
            </span>
          </div>
        </article>

        <article class="gm-kpi">
          <div class="gm-kpi-label">
            {{
              hasBaseArm && activeSummary.delta_vs_base_pct != null
                ? isZh
                  ? '落盘量 & 重构前后 A/B'
                  : 'SPILL & REFACTOR A/B'
                : isZh
                  ? '全套磁盘落盘量 (Spill)'
                  : 'TOTAL DISK SPILL'
            }}
          </div>
          <div class="gm-kpi-val">
            {{ activeSummary.goose_total_spill_gib.toFixed(1) }}<span class="gm-kpi-unit"> GiB</span>
          </div>
          <div class="gm-kpi-sub">
            vs DuckDB {{ activeSummary.duck_total_spill_gib.toFixed(1) }} GiB
            <template v-if="hasBaseArm && activeSummary.delta_vs_base_pct != null">
              · <span class="gm-delta-good">{{ fmtPct(activeSummary.delta_vs_base_pct) }} vs {{ currentRun.base_revision }}</span>
            </template>
          </div>
        </article>
      </section>

      <!-- ClickBench-Style Interactive Scoreboard Bar Race -->
      <section class="gm-panel">
        <div class="gm-panel-head">
          <div>
            <h2 class="gm-h2">{{ isZh ? '引擎对比排行榜' : 'Engine Leaderboard' }}</h2>
            <p class="gm-panel-sub">
              {{
                isZh
                  ? '按套件与指标即时切换，直观对比总耗时、几何平均、峰值内存与磁盘落盘。'
                  : 'Switch suite and metric live — compare wall time, geomean ratio, peak RSS, and disk spill.'
              }}
            </p>
          </div>
          <div class="gm-controls">
            <div class="gm-seg" role="group" :aria-label="isZh ? '查询套件' : 'Suite'">
              <button type="button" :class="{ active: selectedSuite === 'all' }" @click="selectedSuite = 'all'">
                {{ isZh ? '全部 121Q' : 'All 121Q' }}
              </button>
              <button type="button" :class="{ active: selectedSuite === 'tpch' }" @click="selectedSuite = 'tpch'">
                TPC-H 22Q
              </button>
              <button type="button" :class="{ active: selectedSuite === 'tpcds' }" @click="selectedSuite = 'tpcds'">
                TPC-DS 99Q
              </button>
            </div>
            <div class="gm-seg" role="group" :aria-label="isZh ? '指标' : 'Metric'">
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
          </div>
        </div>

        <div class="gm-bars">
          <div v-for="bar in leaderboardBars" :key="bar.id" class="gm-bar-row">
            <div class="gm-bar-meta">
              <div class="gm-bar-name">
                <span :class="{ 'gm-name-primary': bar.isPrimary }">{{ bar.name }}</span>
                <span v-if="bar.hasOom" class="gm-badge-oom">OOM: {{ bar.oomList?.join(', ') }}</span>
              </div>
              <div class="gm-bar-sub">{{ bar.sub }}</div>
            </div>
            <div class="gm-bar-track">
              <div
                class="gm-bar-fill"
                :class="{ primary: bar.isPrimary, peer: !bar.isPrimary }"
                :style="{ width: `${bar.pct}%` }"
              />
            </div>
            <div class="gm-bar-val">
              <span class="gm-val-num">{{ bar.display }}</span>
              <span class="gm-val-badge" :class="{ good: bar.isPrimary, oom: bar.hasOom }">{{ bar.badge }}</span>
            </div>
          </div>
        </div>
      </section>

      <!-- GooseDB Signature 121-Query Speedup Skyline -->
      <section class="gm-panel">
        <div class="gm-panel-head">
          <div>
            <h2 class="gm-h2">{{ isZh ? '121 题加速比天际线（悬停或点击查明细）' : '121-Query Speedup Skyline (Hover or Click)' }}</h2>
            <p class="gm-panel-sub">
              {{
                isZh
                  ? '对数坐标柱状图：橙色向上表示 GooseDB 更快（越高达 42.8×），深灰向下表示 DuckDB 更快，红色标记 DuckDB OOM。'
                  : 'Log-scale per-query DuckDB / GooseDB ratio: orange bars above 1.0× are GooseDB wins (up to 42.8×), slate bars below are DuckDB wins, crimson marks DuckDB OOM.'
              }}
            </p>
          </div>
          <div v-if="inspectedQuery" class="gm-inspector">
            <span class="gm-ins-id">{{ inspectedQuery.id }}</span>
            <span class="gm-ins-item">GooseDB <strong>{{ fmtSec(inspectedQuery.goose_s) }}</strong></span>
            <span v-if="hasBaseArm && inspectedQuery.base_s != null" class="gm-ins-item">
              {{ currentRun.base_revision }} <strong>{{ fmtSec(inspectedQuery.base_s) }}</strong>
              ({{ fmtPct(inspectedQuery.delta_vs_base_pct) }})
            </span>
            <span class="gm-ins-item">
              DuckDB
              <strong v-if="inspectedQuery.duck_status === 'ok'">{{ fmtSec(inspectedQuery.duck_s) }}</strong>
              <strong v-else class="gm-text-oom">OOM</strong>
            </span>
            <span class="gm-ins-item">
              <strong v-if="inspectedQuery.duck_status !== 'ok'" class="gm-text-oom">GooseDB only</strong>
              <strong v-else :class="(inspectedQuery.speedup_vs_duck ?? 1) >= 1 ? 'gm-delta-good' : ''">
                {{ (inspectedQuery.speedup_vs_duck ?? 1).toFixed(2) }}×
              </strong>
            </span>
            <span class="gm-ins-item">
              RSS {{ inspectedQuery.goose_rss_gib ?? '—' }}G / {{ inspectedQuery.duck_rss_gib ?? 'OOM' }}G
            </span>
          </div>
        </div>

        <div class="gm-skyline-wrap">
          <svg
            :viewBox="`0 0 ${Math.max(skylineQueries.length * 8 + 20, 240)} ${SKY_H}`"
            class="gm-skyline-svg"
            preserveAspectRatio="none"
            @mouseleave="hoveredQueryId = null"
          >
            <!-- Reference gridlines: 1x, 2x, 8x -->
            <line x1="0" :y1="SKY_BASE_Y" :x2="skylineQueries.length * 8 + 20" :y2="SKY_BASE_Y" class="sky-axis" />
            <line x1="0" :y1="SKY_BASE_Y - 18" :x2="skylineQueries.length * 8 + 20" :y2="SKY_BASE_Y - 18" class="sky-grid" />
            <line x1="0" :y1="SKY_BASE_Y - 54" :x2="skylineQueries.length * 8 + 20" :y2="SKY_BASE_Y - 54" class="sky-grid" />

            <g v-for="(q, idx) in skylineQueries" :key="q.id">
              <rect
                :x="10 + idx * 8"
                :y="skylineBarGeom(q).y"
                width="6"
                :height="skylineBarGeom(q).h"
                rx="1.5"
                class="sky-bar"
                :class="[skylineBarGeom(q).cls, { active: inspectedQuery?.id === q.id }]"
                @mouseenter="hoveredQueryId = q.id"
                @click="pinnedQueryId = pinnedQueryId === q.id ? null : q.id; searchText = pinnedQueryId ? q.id : ''"
              />
            </g>
          </svg>
          <div class="gm-skyline-legend">
            <span><i class="lg-dot lg-fast" /> {{ isZh ? 'GooseDB ≥2× 更快' : 'GooseDB ≥2× faster' }}</span>
            <span><i class="lg-dot lg-win" /> {{ isZh ? 'GooseDB 1–2× 更快' : 'GooseDB 1–2× faster' }}</span>
            <span><i class="lg-dot lg-duck" /> {{ isZh ? 'DuckDB 更快' : 'DuckDB faster' }}</span>
            <span><i class="lg-dot lg-oom" /> {{ isZh ? 'DuckDB OOM / GooseDB 稳过' : 'DuckDB OOM / GooseDB OK' }}</span>
          </div>
        </div>
      </section>

      <!-- Full ClickBench-Style Interactive 121-Query Explorer Table -->
      <section class="gm-panel">
        <div class="gm-panel-head">
          <div>
            <h2 class="gm-h2">
              {{ isZh ? `逐题明细矩阵（${filteredQueries.length} / ${currentRun.queries.length}）` : `Per-Query Matrix (${filteredQueries.length} / ${currentRun.queries.length})` }}
            </h2>
            <p class="gm-panel-sub">
              {{ isZh ? '支持按查询名搜索、筛选高亮子集、点击表头排序。' : 'Search by query ID, filter interesting slices, or click any column header to sort.' }}
            </p>
          </div>
          <div class="gm-table-tools">
            <input
              v-model="searchText"
              type="search"
              class="gm-search"
              :placeholder="isZh ? '搜索 Q21, DS72, DS78...' : 'Filter Q21, DS72, DS78...'"
            />
          </div>
        </div>

        <div class="gm-filter-chips">
          <button type="button" class="gm-chip" :class="{ active: queryFilter === 'all' }" @click="queryFilter = 'all'">
            {{ isZh ? '全部' : 'All' }} ({{ currentRun.queries.length }})
          </button>
          <button type="button" class="gm-chip" :class="{ active: queryFilter === 'tpch' }" @click="queryFilter = 'tpch'">
            TPC-H
          </button>
          <button type="button" class="gm-chip" :class="{ active: queryFilter === 'tpcds' }" @click="queryFilter = 'tpcds'">
            TPC-DS
          </button>
          <button type="button" class="gm-chip" :class="{ active: queryFilter === 'fast2x' }" @click="queryFilter = 'fast2x'">
            {{ isZh ? '≥2× 更快' : '≥2× Faster' }}
          </button>
          <button type="button" class="gm-chip" :class="{ active: queryFilter === 'duck_wins' }" @click="queryFilter = 'duck_wins'">
            {{ isZh ? 'DuckDB 更快' : 'DuckDB Wins' }}
          </button>
          <button type="button" class="gm-chip" :class="{ active: queryFilter === 'oom_spill' }" @click="queryFilter = 'oom_spill'">
            {{ isZh ? '含 OOM / 落盘' : 'OOM / Spill' }}
          </button>
          <button
            v-if="hasBaseArm"
            type="button"
            class="gm-chip"
            :class="{ active: queryFilter === 'refactor' }"
            @click="queryFilter = 'refactor'"
          >
            {{ isZh ? '重构变动 ≥5%' : 'Refactor Δ ≥5%' }}
          </button>
        </div>

        <div class="gm-table-scroll">
          <table class="gm-table">
            <thead>
              <tr>
                <th class="sortable" @click="toggleSort('id')">{{ isZh ? '查询' : 'Query' }}</th>
                <th class="num sortable" @click="toggleSort('goose_s')">GooseDB ({{ currentRun.goose_revision }})</th>
                <th v-if="hasBaseArm" class="num sortable" @click="toggleSort('base_s')">
                  {{ currentRun.base_revision }} (A/B)
                </th>
                <th class="num sortable" @click="toggleSort('duck_s')">DuckDB {{ currentRun.duckdb_version }}</th>
                <th class="num sortable" @click="toggleSort('speedup')">{{ isZh ? '加速比' : 'Speedup' }}</th>
                <th class="num sortable" @click="toggleSort('rss')">Peak RSS (G / D)</th>
                <th class="num sortable" @click="toggleSort('spill')">Spill (G / D)</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="q in filteredQueries"
                :key="q.id"
                :class="{ 'row-oom': q.duck_status !== 'ok', 'row-highlight': pinnedQueryId === q.id }"
              >
                <td class="col-id">
                  <span class="qid">{{ q.id }}</span>
                  <span class="qsuite">{{ q.suite.toUpperCase() }}</span>
                </td>
                <td class="num col-goose">{{ fmtSec(q.goose_s) }}</td>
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
                  <span v-else class="gm-badge-oom">OOM ({{ currentRun.memory_gib }}G)</span>
                </td>
                <td class="num">
                  <span v-if="q.duck_status !== 'ok'" class="gm-badge-oom">∞ (Goose OK)</span>
                  <span
                    v-else
                    class="qspeed"
                    :class="(q.speedup_vs_duck ?? 1) >= 2 ? 'fast' : (q.speedup_vs_duck ?? 1) >= 1 ? 'win' : 'lose'"
                  >
                    {{ (q.speedup_vs_duck ?? 1).toFixed(2) }}×
                  </span>
                </td>
                <td class="num col-muted">
                  {{ q.goose_rss_gib != null ? q.goose_rss_gib.toFixed(1) : '—' }}G
                  /
                  {{ q.duck_status === 'ok' && q.duck_rss_gib != null ? `${q.duck_rss_gib.toFixed(1)}G` : 'OOM' }}
                </td>
                <td class="num col-muted">
                  {{ q.goose_spill_gib != null ? q.goose_spill_gib.toFixed(1) : '0.0' }}G
                  /
                  {{ q.duck_status === 'ok' && q.duck_spill_gib != null ? `${q.duck_spill_gib.toFixed(1)}G` : '—' }}
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>

      <!-- Methodology & Conditional Daily Matrix Archival Policy -->
      <section class="gm-panel gm-method">
        <button type="button" class="gm-method-toggle" @click="showMethodology = !showMethodology">
          <span>{{ isZh ? '测试口径、硬件规格与按需每日 m8gd 归档策略' : 'Methodology, Hardware Spec & Conditional Daily m8gd Archive Policy' }}</span>
          <span class="gm-chevron">{{ showMethodology ? '−' : '+' }}</span>
        </button>

        <div v-if="showMethodology" class="gm-method-body">
          <div class="gm-method-grid">
            <div>
              <h3>{{ isZh ? '当前选中运行的硬件与协议' : 'Selected Run Hardware & Protocol' }}</h3>
              <ul>
                <li><strong>{{ isZh ? '实例规格' : 'Instance' }}:</strong> {{ currentRun.hardware.cloud }} <code>{{ currentRun.hardware.instance_type }}</code> ({{ currentRun.hardware.vcpus }} vCPU {{ currentRun.hardware.cpu }}, {{ currentRun.hardware.ram_gib }} GiB RAM, {{ currentRun.hardware.storage }})</li>
                <li><strong>{{ isZh ? '资源上限' : 'Limits' }}:</strong> <code>--threads {{ currentRun.threads }} --memory-gib {{ currentRun.memory_gib }}</code></li>
                <li><strong>{{ isZh ? '冷读协议' : 'Cold-cache protocol' }}:</strong> {{ currentRun.cold_cache_protocol }}</li>
                <li><strong>{{ isZh ? '引擎版本' : 'Engines' }}:</strong> GooseDB <code>{{ currentRun.goose_commit }}</code> vs DuckDB <code>{{ currentRun.duckdb_version }}</code></li>
              </ul>
            </div>
            <div>
              <h3>{{ isZh ? '按需每日 m8gd 归档触发策略（零空跑开销）' : 'Conditional Daily m8gd Trigger Policy (Zero No-Op Spend)' }}</h3>
              <ul>
                <li v-for="t in triggerPolicy.tiers" :key="t.id">
                  <code>{{ t.id }}</code> — <strong>{{ t.instance_type }}</strong> (SF{{ t.scale_factor }}, {{ t.cadence }})
                </li>
              </ul>
              <pre class="gm-code"><code># Check if HEAD touched perf-relevant crates since last archive:
python3 scripts/bench/m8gd_matrix_archive.py --check-diff --exit-code

# Archive a completed cloud run directly into this page:
python3 scripts/bench/m8gd_matrix_archive.py \
  --import-ab SF1000-tpch.json SF1000-tpcds.json \
  --run-id sf1000-m8gd8xl-&lt;sha&gt; --date YYYY-MM-DD</code></pre>
            </div>
          </div>
        </div>
      </section>
    </main>
  </div>
</template>

<style scoped>
.gm-page {
  min-height: 100vh;
  background: var(--bg);
  color: var(--ink);
  padding-bottom: 4rem;
}

.gm-container {
  max-width: 1240px;
  margin: 0 auto;
  padding: 0 1.5rem;
}

.gm-hero {
  border-bottom: 1px solid var(--border);
  padding: 2.5rem 0 2rem;
}

.gm-hero-top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 1rem;
  flex-wrap: wrap;
  margin-bottom: 0.9rem;
}

.gm-eyebrow {
  display: inline-flex;
  align-items: center;
  gap: 0.5rem;
  font-family: var(--font-mono);
  font-size: 0.72rem;
  font-weight: 600;
  letter-spacing: 0.08em;
  color: var(--beak);
  text-transform: uppercase;
}

.gm-dot {
  width: 7px;
  height: 7px;
  border-radius: 999px;
  background: var(--beak);
  box-shadow: 0 0 10px var(--beak);
}

.gm-back-link {
  font-family: var(--font-mono);
  font-size: 0.78rem;
  color: var(--ink-2);
  text-decoration: none;
}

.gm-back-link:hover {
  color: var(--beak);
}

.gm-title {
  margin: 0 0 0.6rem;
  font-size: clamp(1.9rem, 3.4vw, 2.75rem);
  font-weight: 800;
  line-height: 1.12;
  color: var(--ink);
}

.gm-lead {
  margin: 0 0 1.5rem;
  max-width: 760px;
  font-size: 0.98rem;
  line-height: 1.6;
  color: var(--ink-2);
}

.gm-machine-strip {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(230px, 1fr));
  gap: 0.85rem;
}

.gm-machine-card {
  text-align: left;
  padding: 0.95rem 1.05rem;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  cursor: pointer;
  transition: border-color 140ms ease, transform 140ms ease, background-color 140ms ease;
}

.gm-machine-card:hover:not(.gm-machine-slot) {
  border-color: var(--beak);
  transform: translateY(-1px);
}

.gm-machine-card.active {
  border-color: var(--beak);
  box-shadow: inset 0 0 0 1px var(--beak);
  background: linear-gradient(135deg, var(--beak-muted), var(--surface) 60%);
}

.gm-machine-slot {
  opacity: 0.68;
  border-style: dashed;
  cursor: default;
}

.gm-mc-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 0.35rem;
}

.gm-mc-scale {
  font-family: var(--font-mono);
  font-size: 0.72rem;
  font-weight: 700;
  padding: 0.14rem 0.45rem;
  border-radius: 4px;
  background: var(--beak-muted);
  color: var(--beak);
}

.gm-mc-scale-muted {
  background: var(--surface-subtle, rgba(148, 163, 184, 0.14));
  color: var(--ink-2);
}

.gm-mc-speedup {
  font-family: var(--font-mono);
  font-size: 1.05rem;
  font-weight: 800;
  color: var(--ink);
}

.gm-mc-tag {
  font-family: var(--font-mono);
  font-size: 0.68rem;
  color: var(--ink-2);
}

.gm-mc-hw {
  font-weight: 700;
  font-size: 0.95rem;
  color: var(--ink);
  margin-bottom: 0.2rem;
}

.gm-mc-spec {
  font-family: var(--font-mono);
  font-size: 0.73rem;
  color: var(--ink-2);
}

.gm-main {
  padding-top: 1.4rem;
  display: flex;
  flex-direction: column;
  gap: 1.25rem;
}

.gm-ribbon {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.75rem;
}

.gm-ribbon-left,
.gm-ribbon-runs {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.45rem;
}

.gm-ribbon-label {
  font-family: var(--font-mono);
  font-size: 0.75rem;
  color: var(--ink-2);
}

.gm-pill {
  font-family: var(--font-mono);
  font-size: 0.74rem;
  padding: 0.22rem 0.55rem;
  border: 1px solid var(--border);
  border-radius: 5px;
  background: var(--surface);
  color: var(--ink-2);
  text-decoration: none;
}

.gm-pill-accent {
  border-color: var(--beak);
  color: var(--beak);
  font-weight: 700;
}

.gm-pill-link:hover {
  border-color: var(--beak);
  color: var(--beak);
}

.gm-run-chip {
  font-family: var(--font-mono);
  font-size: 0.73rem;
  padding: 0.22rem 0.55rem;
  border: 1px solid var(--border);
  border-radius: 5px;
  background: var(--surface);
  color: var(--ink-2);
  cursor: pointer;
}

.gm-run-chip.active {
  background: var(--beak);
  border-color: var(--beak);
  color: #0b0f17;
  font-weight: 700;
}

.gm-kpis {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
  gap: 0.9rem;
}

.gm-kpi {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  padding: 1rem 1.15rem;
}

.gm-kpi-accent {
  border-color: var(--beak);
  background: linear-gradient(160deg, var(--beak-muted), var(--surface) 58%);
}

.gm-kpi-label {
  font-family: var(--font-mono);
  font-size: 0.69rem;
  font-weight: 600;
  letter-spacing: 0.06em;
  color: var(--ink-2);
  text-transform: uppercase;
  margin-bottom: 0.45rem;
}

.gm-kpi-val {
  font-family: var(--font-mono);
  font-size: 1.95rem;
  font-weight: 800;
  line-height: 1.1;
  color: var(--ink);
  margin-bottom: 0.35rem;
}

.gm-kpi-denom,
.gm-kpi-unit {
  font-size: 1rem;
  font-weight: 600;
  color: var(--ink-2);
}

.gm-kpi-sub {
  font-family: var(--font-mono);
  font-size: 0.75rem;
  color: var(--ink-2);
}

.gm-delta-good {
  color: var(--ok, #22c55e);
  font-weight: 700;
}

.gm-text-oom {
  color: var(--err, #ef4444);
}

.gm-badge-oom {
  display: inline-block;
  font-family: var(--font-mono);
  font-size: 0.7rem;
  font-weight: 700;
  padding: 0.1rem 0.42rem;
  border-radius: 4px;
  background: rgba(239, 68, 68, 0.14);
  color: var(--err, #f87171);
  border: 1px solid rgba(239, 68, 68, 0.35);
}

.gm-panel {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius-lg);
  padding: 1.2rem 1.3rem;
}

.gm-panel-head {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  gap: 1rem;
  flex-wrap: wrap;
  margin-bottom: 1rem;
}

.gm-h2 {
  margin: 0 0 0.25rem;
  font-size: 1.12rem;
  font-weight: 700;
  color: var(--ink);
  border: 0;
  padding: 0;
}

.gm-panel-sub {
  margin: 0;
  font-size: 0.84rem;
  color: var(--ink-2);
}

.gm-controls {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem;
}

.gm-seg {
  display: inline-flex;
  border: 1px solid var(--border);
  border-radius: 6px;
  overflow: hidden;
  background: var(--bg);
}

.gm-seg button {
  border: 0;
  background: transparent;
  color: var(--ink-2);
  font-family: var(--font-mono);
  font-size: 0.75rem;
  font-weight: 600;
  padding: 0.38rem 0.7rem;
  cursor: pointer;
}

.gm-seg button.active {
  background: var(--beak);
  color: #0b0f17;
}

.gm-bars {
  display: flex;
  flex-direction: column;
  gap: 0.85rem;
}

.gm-bar-row {
  display: grid;
  grid-template-columns: minmax(190px, 240px) 1fr minmax(140px, 185px);
  align-items: center;
  gap: 1rem;
}

.gm-bar-name {
  display: flex;
  align-items: center;
  gap: 0.45rem;
  flex-wrap: wrap;
  font-family: var(--font-mono);
  font-size: 0.86rem;
  font-weight: 700;
}

.gm-name-primary {
  color: var(--beak);
}

.gm-bar-sub {
  font-size: 0.74rem;
  color: var(--ink-2);
  margin-top: 0.12rem;
}

.gm-bar-track {
  height: 22px;
  border-radius: 5px;
  background: var(--bg);
  border: 1px solid var(--border);
  overflow: hidden;
  padding: 2px;
}

.gm-bar-fill {
  height: 100%;
  border-radius: 3px;
  transition: width 220ms ease;
}

.gm-bar-fill.primary {
  background: linear-gradient(90deg, #ff5c00, #ff8533);
}

.gm-bar-fill.peer {
  background: var(--chart-peer, #64748b);
}

.gm-bar-val {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: 0.5rem;
  font-family: var(--font-mono);
}

.gm-val-num {
  font-size: 0.92rem;
  font-weight: 700;
}

.gm-val-badge {
  font-size: 0.72rem;
  padding: 0.14rem 0.42rem;
  border-radius: 4px;
  border: 1px solid var(--border);
  color: var(--ink-2);
}

.gm-val-badge.good {
  border-color: var(--beak);
  background: var(--beak-muted);
  color: var(--beak);
  font-weight: 700;
}

.gm-val-badge.oom {
  border-color: rgba(239, 68, 68, 0.4);
  color: var(--err, #f87171);
}

/* Skyline */
.gm-inspector {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.65rem;
  padding: 0.42rem 0.75rem;
  border-radius: 6px;
  border: 1px solid var(--border);
  background: var(--bg);
  font-family: var(--font-mono);
  font-size: 0.76rem;
}

.gm-ins-id {
  font-weight: 800;
  color: var(--beak);
}

.gm-skyline-wrap {
  width: 100%;
}

.gm-skyline-svg {
  width: 100%;
  height: 162px;
  display: block;
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 8px;
}

.sky-axis {
  stroke: var(--border-strong, #64748b);
  stroke-width: 1;
}

.sky-grid {
  stroke: var(--grid-line);
  stroke-dasharray: 3 3;
}

.sky-bar {
  cursor: pointer;
  opacity: 0.86;
  transition: opacity 100ms ease;
}

.sky-bar:hover,
.sky-bar.active {
  opacity: 1;
  stroke: var(--ink);
  stroke-width: 0.8;
}

.bar-fast {
  fill: #ff5c00;
}

.bar-win {
  fill: #f97316;
}

.bar-duck {
  fill: #64748b;
}

.bar-oom {
  fill: #ef4444;
}

.gm-skyline-legend {
  display: flex;
  flex-wrap: wrap;
  gap: 1rem;
  margin-top: 0.55rem;
  font-family: var(--font-mono);
  font-size: 0.73rem;
  color: var(--ink-2);
}

.lg-dot {
  display: inline-block;
  width: 9px;
  height: 9px;
  border-radius: 2px;
  margin-right: 0.35rem;
  vertical-align: -1px;
}

.lg-fast { background: #ff5c00; }
.lg-win { background: #f97316; }
.lg-duck { background: #64748b; }
.lg-oom { background: #ef4444; }

/* Table */
.gm-search {
  font-family: var(--font-mono);
  font-size: 0.8rem;
  padding: 0.42rem 0.75rem;
  border: 1px solid var(--border);
  border-radius: 6px;
  background: var(--bg);
  color: var(--ink);
  min-width: 210px;
}

.gm-search:focus {
  outline: none;
  border-color: var(--beak);
}

.gm-filter-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 0.45rem;
  margin-bottom: 0.9rem;
}

.gm-chip {
  font-family: var(--font-mono);
  font-size: 0.74rem;
  padding: 0.25rem 0.62rem;
  border: 1px solid var(--border);
  border-radius: 999px;
  background: var(--bg);
  color: var(--ink-2);
  cursor: pointer;
}

.gm-chip.active {
  background: var(--beak-muted);
  border-color: var(--beak);
  color: var(--beak);
  font-weight: 700;
}

.gm-table-scroll {
  overflow-x: auto;
  border: 1px solid var(--border);
  border-radius: 8px;
}

.gm-table {
  width: 100%;
  border-collapse: collapse;
  font-family: var(--font-mono);
  font-size: 0.8rem;
  margin: 0;
}

.gm-table th,
.gm-table td {
  padding: 0.5rem 0.75rem;
  border-bottom: 1px solid var(--border);
  white-space: nowrap;
}

.gm-table thead th {
  background: var(--bg);
  color: var(--ink-2);
  font-size: 0.72rem;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  text-align: left;
}

.gm-table th.num,
.gm-table td.num {
  text-align: right;
}

.gm-table th.sortable {
  cursor: pointer;
  user-select: none;
}

.gm-table th.sortable:hover {
  color: var(--beak);
}

.gm-table tbody tr:hover {
  background: var(--beak-muted);
}

.gm-table tbody tr.row-oom {
  background: rgba(239, 68, 68, 0.07);
}

.gm-table tbody tr.row-highlight {
  outline: 1px solid var(--beak);
}

.col-id {
  display: flex;
  align-items: center;
  gap: 0.45rem;
}

.qid {
  font-weight: 700;
  color: var(--ink);
}

.qsuite {
  font-size: 0.65rem;
  padding: 0.08rem 0.34rem;
  border-radius: 3px;
  background: var(--bg);
  border: 1px solid var(--border);
  color: var(--ink-2);
}

.col-goose {
  font-weight: 700;
  color: var(--ink);
}

.col-muted {
  color: var(--ink-2);
}

.qdelta {
  margin-left: 0.35rem;
  font-size: 0.72rem;
  color: var(--ink-2);
}

.qdelta.good {
  color: var(--ok, #22c55e);
  font-weight: 700;
}

.qdelta.warn {
  color: var(--warn, #f59e0b);
  font-weight: 700;
}

.qspeed {
  font-weight: 700;
  padding: 0.1rem 0.4rem;
  border-radius: 4px;
}

.qspeed.fast {
  background: var(--beak-muted);
  color: var(--beak);
}

.qspeed.win {
  color: var(--ok, #22c55e);
}

.qspeed.lose {
  color: var(--ink-2);
}

/* Methodology */
.gm-method {
  padding: 0;
  overflow: hidden;
}

.gm-method-toggle {
  width: 100%;
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 1rem 1.3rem;
  border: 0;
  background: transparent;
  color: var(--ink);
  font-weight: 700;
  font-size: 0.95rem;
  cursor: pointer;
  text-align: left;
}

.gm-chevron {
  font-family: var(--font-mono);
  font-size: 1.2rem;
  color: var(--beak);
}

.gm-method-body {
  padding: 0 1.3rem 1.3rem;
  border-top: 1px solid var(--border);
}

.gm-method-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
  gap: 1.4rem;
  padding-top: 1rem;
  font-size: 0.85rem;
  color: var(--ink-2);
}

.gm-method-grid h3 {
  margin: 0 0 0.5rem;
  font-size: 0.92rem;
  color: var(--ink);
}

.gm-method-grid ul {
  margin: 0 0 0.75rem;
  padding-left: 1.1rem;
  line-height: 1.65;
}

.gm-code {
  margin: 0;
  padding: 0.75rem 0.9rem;
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 6px;
  font-family: var(--font-mono);
  font-size: 0.75rem;
  overflow-x: auto;
  color: var(--ink);
}

@media (max-width: 720px) {
  .gm-bar-row {
    grid-template-columns: 1fr;
    gap: 0.35rem;
  }
  .gm-bar-val {
    justify-content: flex-start;
  }
}
</style>
