<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { DDZ_ENGINE_COMPARE, DDZ_RF_22Q } from './data/ddzRfData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const view = ref<'engine' | 'queries'>('engine')
const selQIdx = ref(16) // Q17 default highlight

const selQ = computed(() => DDZ_RF_22Q[selQIdx.value] ?? DDZ_RF_22Q[0])

const maxEngineWall = 920
const maxEngineShuf = 880
const maxQShuf = 160000 // MiB (Q09 = 155,957 MiB)

function toneColor(tone: string) {
  if (tone === 'blue') return 'var(--blog-fig-blue)'
  if (tone === 'teal') return 'var(--blog-fig-green)'
  if (tone === 'orange') return 'var(--blog-fig-orange)'
  return 'var(--blog-fig-muted)'
}
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-ddz-rf-compare">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '对照视图切换' : 'Comparison view'">
          <button type="button" :aria-pressed="view === 'engine'" @click="view = 'engine'">
            {{ isZh ? '16 节点总览' : '16-Node Overview' }}
          </button>
          <button type="button" :aria-pressed="view === 'queries'" @click="view = 'queries'">
            {{ isZh ? '22 题逐题 Shuffle' : 'Per-Query Shuffle (22Q)' }}
          </button>
        </div>
      </div>

      <!-- View 1: Same-hardware paired Shuffle + Wall Clock -->
      <svg
        v-if="view === 'engine'"
        viewBox="0 0 680 218"
        role="img"
        class="rf-cmp-svg"
        :aria-label="
          isZh
            ? '同硬件 16 节点 SF1000 上 GooseDB 与 duckdb-scales-zero 的 S3 Shuffle 与总耗时对照图'
            : 'Same-hardware 16-node SF1000 comparison of S3 shuffle and total wall time'
        "
      >
        <text x="200" y="18" font-size="11" font-weight="700" class="bf-t-fg">
          Shuffle (GiB)
        </text>
        <text x="448" y="18" font-size="11" font-weight="700" class="bf-t-fg">
          {{ isZh ? '22 题总耗时 (s)' : '22Q Wall (s)' }}
        </text>

        <g v-for="(row, i) in DDZ_ENGINE_COMPARE" :key="row.id" :transform="`translate(0, ${30 + i * 46})`">
          <text x="10" y="15" font-size="11.5" :font-weight="row.id === 'ddz-rf' ? '700' : '600'" class="bf-t-fg">
            {{ isZh ? row.labelZh : row.labelEn }}
          </text>
          <text x="10" y="30" font-size="9.5" fill="var(--blog-fig-muted)">
            {{ isZh ? row.subZh : row.subEn }}
          </text>

          <rect x="200" y="4" width="186" height="20" rx="4" fill="var(--blog-fig-neutral)" />
          <rect
            x="200"
            y="4"
            :width="Math.max(4, (row.shuffleGib / maxEngineShuf) * 186)"
            height="20"
            rx="4"
            :fill="toneColor(row.tone)"
            fill-opacity="0.75"
          />
          <text x="392" y="18" font-size="10.5" font-weight="700" class="bf-t-fg">
            {{ row.shuffleGib.toFixed(0) }}G
          </text>

          <rect x="448" y="4" width="174" height="20" rx="4" fill="var(--blog-fig-neutral)" />
          <rect
            x="448"
            y="4"
            :width="Math.max(4, (row.wallS / maxEngineWall) * 174)"
            height="20"
            rx="4"
            :fill="toneColor(row.tone)"
            fill-opacity="0.92"
          />
          <text x="628" y="18" font-size="10.5" font-weight="700" class="bf-t-fg">
            {{ row.wallS.toFixed(0) }}s
          </text>
        </g>
      </svg>

      <!-- View 2: 22-Query Shuffle Cut Bar Chart -->
      <svg
        v-else
        viewBox="0 0 680 226"
        role="img"
        class="rf-cmp-svg rf-clickable"
        :aria-label="
          isZh
            ? '22 道 TPC-H SF1000 查询开启纯 SQL 三层 Runtime Filter 前后的 S3 Shuffle 对比'
            : 'Per-query S3 shuffle before and after pure-SQL runtime filters across 22 queries'
        "
      >
        <g v-for="(q, idx) in DDZ_RF_22Q" :key="q.q" @click="selQIdx = idx" @mouseenter="selQIdx = idx">
          <rect
            :x="40 + idx * 28.5"
            y="14"
            width="25"
            height="172"
            rx="4"
            :fill="selQIdx === idx ? 'var(--blog-fig-neutral)' : 'transparent'"
            :fill-opacity="selQIdx === idx ? 0.8 : 0"
          />
          <rect
            :x="43 + idx * 28.5"
            :y="178 - Math.max(1, (q.baseShufMib / maxQShuf) * 156)"
            width="9"
            :height="Math.max(1, (q.baseShufMib / maxQShuf) * 156)"
            rx="2"
            fill="var(--blog-fig-muted)"
            fill-opacity="0.65"
          />
          <rect
            :x="53 + idx * 28.5"
            :y="178 - Math.max(1, (q.rfShufMib / maxQShuf) * 156)"
            width="9"
            :height="Math.max(1, (q.rfShufMib / maxQShuf) * 156)"
            rx="2"
            fill="var(--blog-fig-orange)"
            fill-opacity="0.92"
          />
          <text
            :x="52.5 + idx * 28.5"
            y="196"
            text-anchor="middle"
            font-size="9"
            :font-weight="selQIdx === idx ? '700' : '500'"
            :class="selQIdx === idx ? 'bf-t-fg' : ''"
            fill="var(--blog-fig-muted)"
          >
            {{ q.q.slice(1) }}
          </text>
        </g>
        <line x1="36" y1="178" x2="668" y2="178" stroke="var(--blog-fig-line)" />
        <text x="32" y="28" text-anchor="end" font-size="9.5" fill="var(--blog-fig-muted)">156G</text>
        <text x="32" y="104" text-anchor="end" font-size="9.5" fill="var(--blog-fig-muted)">78G</text>
        <text x="32" y="181" text-anchor="end" font-size="9.5" fill="var(--blog-fig-muted)">0</text>
        <!-- Compact Legend -->
        <rect x="210" y="209" width="10" height="8" rx="2" fill="var(--blog-fig-muted)" fill-opacity="0.65" />
        <text x="225" y="217" font-size="10" fill="var(--blog-fig-muted)">
          {{ isZh ? 'Baseline (833.6G)' : 'Baseline (833.6G)' }}
        </text>
        <rect x="348" y="209" width="10" height="8" rx="2" fill="var(--blog-fig-orange)" fill-opacity="0.92" />
        <text x="363" y="217" font-size="10" fill="var(--blog-fig-muted)">
          {{ isZh ? 'RF + AQE (271.9G)' : 'RF + AQE (271.9G)' }}
        </text>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <template v-if="view === 'engine'">
          <template v-if="isZh">
            <b>Shuffle 追平，耗时仍差 1.84×：</b>
            <span class="m">271.9 vs 282.9 GiB，696.7s vs GooseDB S3 379.0s / TCP 246.0s。</span>
          </template>
          <template v-else>
            <b>Same shuffle, 1.84× slower:</b>
            <span class="m">271.9 vs 282.9 GiB, 696.7s vs GooseDB S3 379.0s / TCP 246.0s.</span>
          </template>
        </template>
        <template v-else>
          <b>{{ selQ.q }}</b>
          <span class="m">
            · {{ selQ.baseS.toFixed(1) }}s → <b>{{ selQ.rfS.toFixed(1) }}s</b> ({{ (selQ.baseS / selQ.rfS).toFixed(2) }}×)
            · Shuffle {{ selQ.baseShufMib.toFixed(0) }} → <b>{{ selQ.rfShufMib.toFixed(0) }} MiB</b>
            · {{ isZh ? selQ.tierSummaryZh : selQ.tierSummaryEn }}
          </span>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.rf-cmp-svg {
  width: 100%;
  height: auto;
  display: block;
}
.rf-clickable {
  cursor: pointer;
}
</style>
