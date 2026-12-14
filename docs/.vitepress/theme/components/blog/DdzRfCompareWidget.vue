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
            {{ isZh ? '同硬件 16 节点对照（Shuffle vs 耗时）' : 'Same-Hardware 16-Node Gap (Shuffle vs Wall)' }}
          </button>
          <button type="button" :aria-pressed="view === 'queries'" @click="view = 'queries'">
            {{ isZh ? '全量 22 题 S3 Shuffle 削减' : 'All 22 Queries S3 Shuffle Cut' }}
          </button>
        </div>
      </div>

      <!-- View 1: Same-hardware paired Shuffle + Wall Clock -->
      <svg
        v-if="view === 'engine'"
        viewBox="0 0 680 238"
        role="img"
        class="rf-cmp-svg"
        :aria-label="
          isZh
            ? '同硬件 16 节点 SF1000 上 GooseDB 与 duckdb-scales-zero 的 S3 Shuffle 字节数与 22 题总耗时对照图'
            : 'Same-hardware 16-node SF1000 comparison of S3 shuffle bytes and total 22-query wall time across GooseDB and duckdb-scales-zero'
        "
      >
        <text x="235" y="18" font-size="11" font-weight="700" class="bf-t-fg">
          {{ isZh ? '22 题总 Shuffle (GiB)' : 'Total Shuffle (GiB)' }}
        </text>
        <text x="465" y="18" font-size="11" font-weight="700" class="bf-t-fg">
          {{ isZh ? '22 题总耗时 (s)' : 'Total Wall Clock (s)' }}
        </text>

        <g v-for="(row, i) in DDZ_ENGINE_COMPARE" :key="row.id" :transform="`translate(0, ${32 + i * 50})`">
          <text x="10" y="16" font-size="11.5" :font-weight="row.id === 'ddz-rf' ? '700' : '600'" class="bf-t-fg">
            {{ isZh ? row.labelZh : row.labelEn }}
          </text>
          <text x="10" y="32" font-size="9.5" fill="var(--blog-fig-muted)">
            {{ isZh ? row.subZh : row.subEn }}
          </text>

          <!-- Shuffle bar -->
          <rect x="235" y="4" width="165" height="20" rx="4" fill="var(--blog-fig-neutral)" />
          <rect
            x="235"
            y="4"
            :width="Math.max(4, (row.shuffleGib / maxEngineShuf) * 165)"
            height="20"
            rx="4"
            :fill="toneColor(row.tone)"
            fill-opacity="0.75"
          />
          <text x="406" y="18" font-size="10.5" font-weight="700" class="bf-t-fg">
            {{ row.shuffleGib.toFixed(1) }}G
          </text>

          <!-- Wall bar -->
          <rect x="465" y="4" width="155" height="20" rx="4" fill="var(--blog-fig-neutral)" />
          <rect
            x="465"
            y="4"
            :width="Math.max(4, (row.wallS / maxEngineWall) * 155)"
            height="20"
            rx="4"
            :fill="toneColor(row.tone)"
            fill-opacity="0.92"
          />
          <text x="626" y="18" font-size="10.5" font-weight="700" class="bf-t-fg">
            {{ row.wallS.toFixed(1) }}s
          </text>
        </g>
      </svg>

      <!-- View 2: 22-Query Shuffle Cut Bar Chart -->
      <svg
        v-else
        viewBox="0 0 680 232"
        role="img"
        class="rf-cmp-svg rf-clickable"
        :aria-label="
          isZh
            ? '22 道 TPC-H SF1000 查询开启纯 SQL 三层 Runtime Filter 前后的 S3 Shuffle 字节对比图'
            : 'Per-query S3 shuffle MiB before and after pure-SQL three-tier runtime filters across all 22 SF1000 TPC-H queries'
        "
      >
        <g v-for="(q, idx) in DDZ_RF_22Q" :key="q.q" @click="selQIdx = idx" @mouseenter="selQIdx = idx">
          <rect
            :x="40 + idx * 28.5"
            y="14"
            width="25"
            height="176"
            rx="4"
            :fill="selQIdx === idx ? 'var(--blog-fig-neutral)' : 'transparent'"
            :fill-opacity="selQIdx === idx ? 0.8 : 0"
          />
          <!-- Baseline bar -->
          <rect
            :x="43 + idx * 28.5"
            :y="182 - Math.max(1, (q.baseShufMib / maxQShuf) * 160)"
            width="9"
            :height="Math.max(1, (q.baseShufMib / maxQShuf) * 160)"
            rx="2"
            fill="var(--blog-fig-muted)"
            fill-opacity="0.65"
          />
          <!-- RF+AQE bar -->
          <rect
            :x="53 + idx * 28.5"
            :y="182 - Math.max(1, (q.rfShufMib / maxQShuf) * 160)"
            width="9"
            :height="Math.max(1, (q.rfShufMib / maxQShuf) * 160)"
            rx="2"
            fill="var(--blog-fig-orange)"
            fill-opacity="0.92"
          />
          <text
            :x="52.5 + idx * 28.5"
            y="202"
            text-anchor="middle"
            font-size="9"
            :font-weight="selQIdx === idx ? '700' : '500'"
            :class="selQIdx === idx ? 'bf-t-fg' : ''"
            fill="var(--blog-fig-muted)"
          >
            {{ q.q.slice(1) }}
          </text>
        </g>
        <line x1="36" y1="182" x2="668" y2="182" stroke="var(--blog-fig-line)" />
        <text x="32" y="28" text-anchor="end" font-size="9.5" fill="var(--blog-fig-muted)">156G</text>
        <text x="32" y="106" text-anchor="end" font-size="9.5" fill="var(--blog-fig-muted)">78G</text>
        <text x="32" y="185" text-anchor="end" font-size="9.5" fill="var(--blog-fig-muted)">0</text>
        <text x="352" y="222" text-anchor="middle" font-size="10" fill="var(--blog-fig-muted)">
          {{
            isZh
              ? '灰柱 = 基线无 RF（共 833.6 GiB） · 橙柱 = 纯 SQL 三层 RF + AQE（共 271.9 GiB，点击/悬停查看单题）'
              : 'Gray = Baseline RF off (833.6 GiB) · Orange = Pure-SQL 3-tier RF + AQE (271.9 GiB; hover or click a query)'
          }}
        </text>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <template v-if="view === 'engine'">
          <template v-if="isZh">
            <b>核心反转：</b>
            <span class="m">纯 SQL RF 把 S3 Shuffle 从 833.6 GiB 压到 271.9 GiB（略低于 GooseDB S3 的 282.9 GiB），但 22 题总耗时仍比 GooseDB S3 慢 1.84×（696.7s 对 379.0s）、比 Direct TCP 慢 2.83×（对 246.0s）。</span>
          </template>
          <template v-else>
            <b>The twist:</b>
            <span class="m">Pure-SQL RF cuts S3 shuffle from 833.6 GiB down to 271.9 GiB (slightly below GooseDB S3’s 282.9 GiB), yet total 22-query time stays 1.84× slower than GooseDB S3 (696.7s vs 379.0s) and 2.83× slower than Direct TCP (246.0s).</span>
          </template>
        </template>
        <template v-else>
          <b>{{ selQ.q }}</b>
          <span class="m">
            · {{ isZh ? '耗时' : 'Wall' }} {{ selQ.baseS.toFixed(2) }}s → <b>{{ selQ.rfS.toFixed(2) }}s</b>
            ({{ (selQ.baseS / selQ.rfS).toFixed(2) }}×)
            · Shuffle {{ selQ.baseShufMib.toFixed(1) }} → <b>{{ selQ.rfShufMib.toFixed(1) }} MiB</b>
            <template v-if="selQ.baseShufMib > 0">
              ({{ ((1 - selQ.rfShufMib / selQ.baseShufMib) * 100).toFixed(1) }}% {{ isZh ? '削减' : 'cut' }})
            </template>
            <template v-if="selQ.gooseS3S">
              · GooseDB S3 {{ selQ.gooseS3S.toFixed(2) }}s / TCP {{ selQ.gooseTcpS?.toFixed(2) }}s
            </template>
            <br />
            {{ isZh ? selQ.tierSummaryZh : selQ.tierSummaryEn }}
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
