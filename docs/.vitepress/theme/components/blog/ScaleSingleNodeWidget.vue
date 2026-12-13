<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { SF1000_CALLOUTS, SF1000_SINGLE_ROWS, type Sf1000SingleRow } from './data/scalePart2Data'
import { plotPointer } from './plotPointer'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const root = ref<HTMLElement | null>(null)
const narrow = ref(false)
let ro: ResizeObserver | null = null
onMounted(() => {
  if (!root.value || typeof ResizeObserver === 'undefined') return
  ro = new ResizeObserver((e) => (narrow.value = e[0].contentRect.width < 520))
  ro.observe(root.value)
})
onBeforeUnmount(() => ro?.disconnect())

const metric = ref<'ratio' | 'rss'>('ratio')
const suite = ref<'all' | 'tpch' | 'tpcds'>('all')
const selName = ref('DS72')

const sortedRatio = [...SF1000_SINGLE_ROWS].sort((a, b) => a.ratio - b.ratio)
const sortedRss = [...SF1000_SINGLE_ROWS].sort((a, b) => Math.max(b.duckRssGib, b.gooseRssGib) - Math.max(a.duckRssGib, a.gooseRssGib))

function inSuite(r: Sf1000SingleRow): boolean {
  return suite.value === 'all' || r.suite === suite.value
}

const activeRows = computed(() => {
  const base = metric.value === 'ratio' ? sortedRatio : sortedRss
  if (metric.value === 'rss') {
    const filtered = base.filter(inSuite)
    return filtered.slice(0, 24)
  }
  return base
})

const RMIN = 0.045
const RMAX = 1.3
const ratioTicks = [0.05, 0.1, 0.2, 0.3, 0.5, 0.7, 1.0, 1.2]
const rssTicks = [0, 50, 100, 150, 192]

const geo = computed(() => {
  const n = narrow.value
  const W = n ? 360 : 680
  const H = n ? 255 : 280
  const X0 = n ? 40 : 50
  const X1 = W - 12
  const Y1 = 30
  const Y0 = H - 36
  const count = Math.max(1, activeRows.value.length)
  const step = (X1 - X0) / count
  const cx = (i: number) => X0 + (i + 0.5) * step
  const yRatio = (r: number) => {
    const clamped = Math.max(RMIN, Math.min(RMAX, r))
    return Y0 - (Math.log(clamped / RMIN) / Math.log(RMAX / RMIN)) * (Y0 - Y1)
  }
  const yRss = (gib: number) => Y0 - (Math.max(0, Math.min(205, gib)) / 205) * (Y0 - Y1)
  return { W, H, X0, X1, Y0, Y1, step, cx, yRatio, yRss }
})

const dotR = computed(() => (narrow.value ? 2.2 : 3.0))

const ratioMarks = computed(() => {
  const { cx, yRatio } = geo.value
  return sortedRatio.map((r, i) => ({
    ...r,
    i,
    cx: cx(i),
    cy: yRatio(r.ratio),
    on: inSuite(r),
    callout: SF1000_CALLOUTS.includes(r.q),
  }))
})

const LABEL_POS: Record<string, [number, number, 'start' | 'middle' | 'end']> = {
  DS72: [10, 4, 'start'],
  DS82: [10, 4, 'start'],
  DS64: [0, -11, 'middle'],
  DS75: [0, 16, 'middle'],
  Q18: [0, -11, 'middle'],
  DS47: [0, 16, 'middle'],
  Q08: [0, 16, 'middle'],
  DS97: [-8, -10, 'end'],
}

const callouts = computed(() =>
  ratioMarks.value
    .filter((m) => m.callout && m.on)
    .map((m) => {
      const [dx, dy, anchor] = LABEL_POS[m.q] ?? [0, -11, 'middle']
      return { ...m, lx: m.cx + dx, ly: m.cy + dy, anchor }
    }),
)

const sel = computed(() => {
  const rows = activeRows.value
  return rows.find((r) => r.q === selName.value && inSuite(r)) ?? rows.find(inSuite) ?? rows[0]
})

const summary = computed(() => {
  const s = SF1000_SINGLE_ROWS.filter(inSuite)
  const g = s.reduce((a, r) => a + r.gooseS, 0)
  const d = s.reduce((a, r) => a + r.duckS, 0)
  const gm = Math.exp(s.reduce((a, r) => a + Math.log(r.ratio), 0) / s.length)
  const wins = s.filter((r) => r.ratio < 1.0).length
  const maxG = Math.max(...s.map((r) => r.gooseRssGib))
  const maxD = Math.max(...s.map((r) => r.duckRssGib))
  return { n: s.length, g, d, gm, wins, maxG, maxD }
})

function nearestRatioIdx(i: number): number {
  let best = -1
  for (let k = 0; k < sortedRatio.length; k++) {
    if (!inSuite(sortedRatio[k])) continue
    if (best < 0 || Math.abs(k - i) < Math.abs(best - i)) best = k
  }
  return best
}

function pick(evt: PointerEvent | MouseEvent) {
  const svg = evt.currentTarget as SVGSVGElement
  const rect = svg.getBoundingClientRect()
  if (!rect.width) return
  const vx = ((evt.clientX - rect.left) / rect.width) * geo.value.W
  const { X0, X1, step } = geo.value
  if ((evt as PointerEvent).pointerType !== 'touch' && evt.type === 'pointermove') {
    if (vx < X0 - 8 || vx > X1 + 8) return
  }
  const idx = Math.max(0, Math.min(activeRows.value.length - 1, Math.floor((vx - X0) / step)))
  if (metric.value === 'ratio') {
    const k = nearestRatioIdx(idx)
    if (k >= 0) selName.value = sortedRatio[k].q
  } else {
    selName.value = activeRows.value[idx].q
  }
}

const ptr = plotPointer(pick)

watch([suite, metric], () => {
  const rows = activeRows.value
  if (rows.some((r) => r.q === selName.value && inSuite(r))) return
  const first = rows.find(inSuite) ?? rows[0]
  if (first) selName.value = first.q
})

function fmtS(v: number): string {
  return v < 1 ? v.toFixed(3) : v.toFixed(2)
}

const suiteLabels = computed(() =>
  isZh.value
    ? [
        ['all', '全部 121'],
        ['tpch', 'TPC-H 22'],
        ['tpcds', 'TPC-DS 99'],
      ]
    : [
        ['all', 'All 121'],
        ['tpch', 'TPC-H 22'],
        ['tpcds', 'TPC-DS 99'],
      ],
)
</script>

<template>
  <figure class="blog-figure-wide">
    <div ref="root" class="blog-widget" id="w-sf1000-single">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '指标切换' : 'Metric'">
          <button type="button" :aria-pressed="metric === 'ratio'" @click="metric = 'ratio'">
            {{ isZh ? '墙钟比值 vs DuckDB' : 'Wall Ratio vs DuckDB' }}
          </button>
          <button type="button" :aria-pressed="metric === 'rss'" @click="metric = 'rss'">
            {{ isZh ? '峰值内存 Top 24' : 'Top-24 Peak RSS' }}
          </button>
        </div>
        <div class="blog-seg" role="group" :aria-label="isZh ? '题集筛选' : 'Suite'">
          <button
            v-for="[k, lbl] in suiteLabels"
            :key="k"
            type="button"
            :aria-pressed="suite === k"
            @click="suite = k as 'all' | 'tpch' | 'tpcds'"
          >
            {{ lbl }}
          </button>
        </div>
        <span class="sn-legend">
          <template v-if="metric === 'ratio'">
            <i class="sn-sw sn-goose" aria-hidden="true" />{{ isZh ? `GooseDB 胜 (${summary.wins})` : `GooseDB faster (${summary.wins})` }}
            <i class="sn-sw sn-duck" aria-hidden="true" />{{ isZh ? `落后 (${summary.n - summary.wins})` : `Slower (${summary.n - summary.wins})` }}
          </template>
          <template v-else>
            <i class="sn-sw sn-goose" aria-hidden="true" />GooseDB
            <i class="sn-sw sn-duck" aria-hidden="true" />DuckDB 2.0.1
          </template>
        </span>
      </div>

      <svg
        :viewBox="`0 0 ${geo.W} ${geo.H}`"
        role="img"
        class="sn-plot"
        @pointerdown="ptr.onPointerdown"
        @pointermove="ptr.onPointermove"
        @pointerup="ptr.onPointerup"
        @pointercancel="ptr.onPointercancel"
        @click="ptr.onClick"
        :aria-label="
          isZh
            ? 'SF1000 1 TB 单机 AWS i8g.8xlarge（32 物理核，冷盘 NVMe）全部 121 道 TPC-H + TPC-DS 查询对比：GooseDB 449.82 秒 vs DuckDB 2.0.1 825.12 秒（1.834× 领先，117/121 胜），峰值内存 59.54 vs 194.32 GiB。'
            : 'SF1000 1 TB single-node AWS i8g.8xlarge (32 physical cores, cold NVMe) 121 TPC-H + TPC-DS queries: GooseDB 449.82 s vs DuckDB 2.0.1 825.12 s (1.834x faster, 117/121 wins), peak RSS 59.54 vs 194.32 GiB.'
        "
      >
        <!-- VIEW 1: WALL RATIO (ALL 121 SORTED) -->
        <template v-if="metric === 'ratio'">
          <text class="bf-t-fg" :x="geo.X0" y="15" font-weight="600">
            {{
              isZh
                ? `配对冷读墙钟比值（GooseDB ÷ DuckDB，对数坐标，< 1.0× 更快 · 几何平均 ${summary.gm.toFixed(2)}×）`
                : `paired cold-cache wall ratio (GooseDB / DuckDB, log scale, < 1.0× faster · geomean ${summary.gm.toFixed(2)}×)`
            }}
          </text>
          <g v-for="t in ratioTicks" :key="'rt-' + t">
            <line
              :class="t === 1.0 ? 'bf-axis' : 'bf-grid'"
              :stroke-width="t === 1.0 ? 1.5 : 1"
              :stroke-dasharray="t === 1.0 ? '4 3' : undefined"
              :x1="geo.X0"
              :x2="geo.X1"
              :y1="geo.yRatio(t)"
              :y2="geo.yRatio(t)"
            />
            <text :x="geo.X0 - 6" :y="geo.yRatio(t) + 3.5" text-anchor="end">
              {{ t < 0.1 ? `${t.toFixed(2)}×` : `${t.toFixed(1)}×` }}
            </text>
          </g>

          <!-- Vertical crosshair for selected query -->
          <line
            v-if="ratioMarks.find((m) => m.q === sel.q)"
            :x1="ratioMarks.find((m) => m.q === sel.q)!.cx"
            :x2="ratioMarks.find((m) => m.q === sel.q)!.cx"
            :y1="geo.Y1"
            :y2="geo.Y0"
            stroke="var(--blog-fig-neutral)"
            stroke-width="5"
            stroke-opacity="0.7"
          />

          <g v-for="m in ratioMarks" :key="'rm-' + m.q">
            <rect
              v-if="m.suite === 'tpch'"
              :x="m.cx - (sel.q === m.q ? dotR + 1.4 : dotR)"
              :y="m.cy - (sel.q === m.q ? dotR + 1.4 : dotR)"
              :width="(sel.q === m.q ? dotR + 1.4 : dotR) * 2"
              :height="(sel.q === m.q ? dotR + 1.4 : dotR) * 2"
              rx="1"
              :fill="m.ratio < 1.0 ? 'var(--blog-fig-blue)' : 'var(--blog-fig-orange)'"
              :fill-opacity="m.on ? (sel.q === m.q ? 1 : 0.9) : 0.14"
            />
            <circle
              v-else
              :cx="m.cx"
              :cy="m.cy"
              :r="sel.q === m.q ? dotR + 1.6 : dotR"
              :fill="m.ratio < 1.0 ? 'var(--blog-fig-blue)' : 'var(--blog-fig-orange)'"
              :fill-opacity="m.on ? (sel.q === m.q ? 1 : 0.85) : 0.14"
            />
          </g>

          <g v-for="c in callouts" :key="'cl-' + c.q">
            <text
              class="bf-t-fg bf-halo"
              :x="c.lx"
              :y="c.ly"
              :text-anchor="c.anchor"
              font-size="9.5"
              font-weight="600"
            >
              {{ c.q }}
            </text>
          </g>

          <text :x="geo.X0" :y="geo.Y0 + 18" font-size="10">
            {{ isZh ? '← 最快（DS72 19.2×）' : '← fastest (DS72 19.2×)' }}
          </text>
          <text :x="(geo.X0 + geo.X1) / 2" :y="geo.Y0 + 18" text-anchor="middle" font-size="10">
            {{ isZh ? '方块 = TPC-H（22 题全胜） · 圆点 = TPC-DS（95/99 胜）' : 'square = TPC-H (22/22 sweep) · dot = TPC-DS (95/99 wins)' }}
          </text>
          <text :x="geo.X1" :y="geo.Y0 + 18" text-anchor="end" font-size="10">
            {{ isZh ? '最慢（4 题合计差 0.40s）→' : 'slowest (4 trailing, 0.40 s total) →' }}
          </text>
        </template>

        <!-- VIEW 2: TOP-24 PEAK RSS -->
        <template v-else>
          <text class="bf-t-fg" :x="geo.X0" y="15" font-weight="600">
            {{
              isZh
                ? `峰值内存最高 24 题 RSS（GiB，192 GiB 查询上限，越低越省 · 峰值 ${summary.maxG.toFixed(1)} vs ${summary.maxD.toFixed(1)} GiB）`
                : `top-24 peak resident memory RSS (GiB, 192 GiB budget, lower is better · max ${summary.maxG.toFixed(1)} vs ${summary.maxD.toFixed(1)} GiB)`
            }}
          </text>
          <g v-for="t in rssTicks" :key="'mt-' + t">
            <line
              :class="t === 192 ? 'bf-axis' : 'bf-grid'"
              :stroke-dasharray="t === 192 ? '4 3' : undefined"
              :x1="geo.X0"
              :x2="geo.X1"
              :y1="geo.yRss(t)"
              :y2="geo.yRss(t)"
            />
            <text :x="geo.X0 - 6" :y="geo.yRss(t) + 3.5" text-anchor="end">{{ t }}G</text>
          </g>

          <rect
            v-for="(r, i) in activeRows"
            :key="'hb-' + r.q"
            :x="geo.X0 + i * geo.step + 1"
            :y="geo.Y1"
            :width="Math.max(2, geo.step - 2)"
            :height="geo.Y0 - geo.Y1"
            rx="2"
            :fill="sel.q === r.q ? 'var(--blog-fig-neutral)' : 'transparent'"
            :fill-opacity="sel.q === r.q ? 0.6 : 0"
          />

          <g v-for="(r, i) in activeRows" :key="'mb-' + r.q">
            <rect
              :x="geo.cx(i) - (narrow ? 4.8 : 7.5)"
              :y="geo.yRss(r.gooseRssGib)"
              :width="narrow ? 4.4 : 6.8"
              :height="Math.max(2, geo.Y0 - geo.yRss(r.gooseRssGib))"
              rx="1.5"
              fill="var(--blog-fig-blue)"
              :fill-opacity="sel.q === r.q ? 1 : 0.85"
            />
            <rect
              :x="geo.cx(i) + 0.4"
              :y="geo.yRss(r.duckRssGib)"
              :width="narrow ? 4.4 : 6.8"
              :height="Math.max(2, geo.Y0 - geo.yRss(r.duckRssGib))"
              rx="1.5"
              fill="var(--blog-fig-orange)"
              :fill-opacity="sel.q === r.q ? 0.98 : 0.78"
            />
            <text
              v-if="!narrow || i % 2 === 0 || sel.q === r.q"
              :class="sel.q === r.q ? 'bf-t-fg' : ''"
              :x="geo.cx(i)"
              :y="geo.Y0 + 16"
              text-anchor="middle"
              :font-weight="sel.q === r.q ? '700' : '500'"
              :font-size="narrow ? 7.5 : 8.5"
            >
              {{ r.q.replace('Q0', 'Q') }}
            </text>
          </g>
        </template>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          <b>{{ sel.q }}</b>
          <span class="m"> · GooseDB </span><b style="color: var(--blog-fig-blue)">{{ fmtS(sel.gooseS) }}s</b>
          <span class="m"> vs DuckDB </span><b style="color: var(--blog-fig-orange)">{{ fmtS(sel.duckS) }}s</b>
          <span class="m">（比值 </span><b>{{ sel.ratio.toFixed(2) }}×</b><span class="m">）</span>
          <span class="m"> · 峰值内存 </span><b>{{ sel.gooseRssGib.toFixed(2) }} GiB</b>
          <span class="m"> vs </span><b>{{ sel.duckRssGib.toFixed(2) }} GiB</b>
          <span class="m"> · CPU </span><b>{{ sel.gooseCpuS.toFixed(0) }}</b><span class="m"> vs </span><b>{{ sel.duckCpuS.toFixed(0) }} 核·秒</b>
          <span class="m"> · NVMe 读 </span><b>{{ sel.gooseReadGib.toFixed(1) }}</b><span class="m"> vs </span><b>{{ sel.duckReadGib.toFixed(1) }} GiB</b>
          <template v-if="sel.gooseSpillGib > 0 || sel.duckSpillGib > 0">
            <span class="m"> · 落盘 </span><b>{{ sel.gooseSpillGib.toFixed(2) }}</b><span class="m"> vs </span><b>{{ sel.duckSpillGib.toFixed(2) }} GiB</b>
          </template>
          <br />
          <span class="m">当前筛选（{{ summary.n }} 题）：总耗时 {{ summary.g.toFixed(2) }}s vs {{ summary.d.toFixed(2) }}s（快 {{ (summary.d / summary.g).toFixed(2) }}×，{{ summary.wins }}/{{ summary.n }} 胜）。</span>
        </template>
        <template v-else>
          <b>{{ sel.q }}</b>
          <span class="m"> · GooseDB </span><b style="color: var(--blog-fig-blue)">{{ fmtS(sel.gooseS) }}s</b>
          <span class="m"> vs DuckDB </span><b style="color: var(--blog-fig-orange)">{{ fmtS(sel.duckS) }}s</b>
          <span class="m"> (ratio </span><b>{{ sel.ratio.toFixed(2) }}×</b><span class="m">)</span>
          <span class="m"> · Peak RSS </span><b>{{ sel.gooseRssGib.toFixed(2) }} GiB</b>
          <span class="m"> vs </span><b>{{ sel.duckRssGib.toFixed(2) }} GiB</b>
          <span class="m"> · CPU </span><b>{{ sel.gooseCpuS.toFixed(0) }}</b><span class="m"> vs </span><b>{{ sel.duckCpuS.toFixed(0) }} core-s</b>
          <span class="m"> · NVMe read </span><b>{{ sel.gooseReadGib.toFixed(1) }}</b><span class="m"> vs </span><b>{{ sel.duckReadGib.toFixed(1) }} GiB</b>
          <template v-if="sel.gooseSpillGib > 0 || sel.duckSpillGib > 0">
            <span class="m"> · Spill </span><b>{{ sel.gooseSpillGib.toFixed(2) }}</b><span class="m"> vs </span><b>{{ sel.duckSpillGib.toFixed(2) }} GiB</b>
          </template>
          <br />
          <span class="m">Selected slice ({{ summary.n }} queries): total {{ summary.g.toFixed(2) }} s vs {{ summary.d.toFixed(2) }} s ({{ (summary.d / summary.g).toFixed(2) }}× faster, {{ summary.wins }}/{{ summary.n }} wins).</span>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.sn-plot {
  touch-action: pan-y;
  user-select: none;
  cursor: pointer;
}
.sn-legend {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  margin-left: auto;
  font-size: 12px;
}
.sn-sw {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 2px;
}
.sn-goose {
  background: var(--blog-fig-blue);
}
.sn-duck {
  background: var(--blog-fig-orange);
  margin-left: 8px;
}
</style>
