<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { DDZ_RF_ABLATION } from './data/ddzRfData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const metric = ref<'wall' | 'shuffle' | 'rss'>('wall')
const selId = ref<typeof DDZ_RF_ABLATION[number]['id']>('SUM')

const row = computed(() => DDZ_RF_ABLATION.find((r) => r.id === selId.value) ?? DDZ_RF_ABLATION[0])

const bars = computed(() => {
  const r = row.value
  const pick = (k: 'off' | 'minmax' | 'bloom' | 'auto') => {
    if (metric.value === 'wall') return k === 'off' ? r.offWallS : k === 'minmax' ? r.minmaxWallS : k === 'bloom' ? r.bloomWallS : r.autoWallS
    if (metric.value === 'shuffle') return k === 'off' ? r.offShufGib : k === 'minmax' ? r.minmaxShufGib : k === 'bloom' ? r.bloomShufGib : r.autoShufGib
    return k === 'off' ? r.offRssGib : k === 'minmax' ? r.minmaxRssGib : k === 'bloom' ? r.bloomRssGib : r.autoRssGib
  }
  const base = pick('off')
  const items = [
    { key: 'off', labelZh: 'Baseline（关闭 RF）', labelEn: 'Baseline (RF off)', val: pick('off'), fill: 'var(--blog-fig-muted)' },
    { key: 'minmax', labelZh: 'Tier 0（仅 Min/Max）', labelEn: 'Tier 0 (Min/Max only)', val: pick('minmax'), fill: 'var(--blog-fig-orange)' },
    { key: 'bloom', labelZh: 'Tier 0 + 2（纯 Bloom）', labelEn: 'Tier 0 + 2 (Bloom only)', val: pick('bloom'), fill: 'var(--blog-fig-red)' },
    { key: 'auto', labelZh: 'Full Auto（三层+熔断+AQE）', labelEn: 'Full Auto (3-tier+cutoff+AQE)', val: pick('auto'), fill: 'var(--blog-fig-blue)' },
  ]
  const maxV = Math.max(1, ...items.map((i) => i.val))
  return items.map((item) => {
    const deltaPct = base > 0 ? ((item.val - base) / base) * 100 : 0
    return { ...item, pct: (item.val / maxV) * 100, deltaPct }
  })
})

function fmt(v: number) {
  if (metric.value === 'wall') return `${v.toFixed(2)}s`
  return `${v.toFixed(metric.value === 'shuffle' && v < 1 ? 2 : 1)} GiB`
}

function fmtDelta(d: number, key: string) {
  if (key === 'off') return isZh.value ? '基线' : 'baseline'
  const sign = d > 0 ? '+' : ''
  return `${sign}${d.toFixed(1)}%`
}
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-ddz-rf-ablation">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '指标选择' : 'Metric selector'">
          <button type="button" :aria-pressed="metric === 'wall'" @click="metric = 'wall'">
            {{ isZh ? '耗时 (s)' : 'Wall Clock (s)' }}
          </button>
          <button type="button" :aria-pressed="metric === 'shuffle'" @click="metric = 'shuffle'">
            {{ isZh ? 'S3 Shuffle (GiB)' : 'S3 Shuffle (GiB)' }}
          </button>
          <button type="button" :aria-pressed="metric === 'rss'" @click="metric = 'rss'">
            {{ isZh ? '峰值 RSS (GiB)' : 'Peak RSS (GiB)' }}
          </button>
        </div>

        <div class="blog-seg rf-q-pills" role="group" :aria-label="isZh ? '查询选择' : 'Query selector'">
          <button
            v-for="item in DDZ_RF_ABLATION"
            :key="item.id"
            type="button"
            :aria-pressed="selId === item.id"
            @click="selId = item.id"
          >
            {{ isZh ? item.labelZh : item.labelEn }}
          </button>
        </div>
      </div>

      <svg
        viewBox="0 0 680 198"
        role="img"
        class="rf-ablation-svg"
        :aria-label="
          isZh
            ? 'Top-5 重 Shuffle 题四档消融（Baseline、Min/Max、纯 Bloom、Full Auto）实测对比图'
            : 'Four-arm ablation comparison across Top-5 shuffle queries (Baseline, Min/Max, Bloom only, Full Auto)'
        "
      >
        <g v-for="(b, idx) in bars" :key="b.key" :transform="`translate(0, ${14 + idx * 45})`">
          <text x="12" y="15" font-size="11.5" :font-weight="b.key === 'auto' ? '700' : '500'" class="bf-t-fg">
            {{ isZh ? b.labelZh : b.labelEn }}
          </text>
          <rect x="210" y="2" width="340" height="22" rx="4" fill="var(--blog-fig-neutral)" />
          <rect
            x="210"
            y="2"
            :width="Math.max(4, (b.pct / 100) * 340)"
            height="22"
            rx="4"
            :fill="b.fill"
            :fill-opacity="b.key === 'auto' ? 0.92 : 0.72"
          />
          <text x="560" y="17" font-size="11.5" font-weight="700" class="bf-t-fg">
            {{ fmt(b.val) }}
          </text>
          <text
            x="668"
            y="17"
            text-anchor="end"
            font-size="10.5"
            :fill="b.deltaPct > 0.5 ? 'var(--blog-fig-red)' : b.deltaPct < -5 ? 'var(--blog-fig-green)' : 'var(--blog-fig-muted)'"
            font-weight="600"
          >
            {{ fmtDelta(b.deltaPct, b.key) }}
          </text>
        </g>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <b>{{ isZh ? row.labelZh : row.labelEn }}</b>
        <span class="m"> · {{ isZh ? row.noteZh : row.noteEn }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.rf-ablation-svg {
  width: 100%;
  height: auto;
  display: block;
}
.rf-q-pills {
  margin-left: auto;
}
</style>
