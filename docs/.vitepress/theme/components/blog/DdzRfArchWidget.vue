<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

type TierKey = 't0' | 't1' | 't2' | 'aqe'
const active = ref<TierKey>('t2')

const tiers = computed(() => [
  {
    key: 't0' as const,
    tabZh: 'Tier 0 · Min/Max',
    tabEn: 'Tier 0 · Min/Max',
    condZh: '全部 Build 边',
    condEn: 'All build edges',
    buildZh: 'COPY (FORMAT parquet, RETURN_STATS)',
    buildEn: 'COPY (FORMAT parquet, RETURN_STATS)',
    coordZh: '合并 min/max；0 行短路',
    coordEn: 'Merge min/max; 0-row skip',
    probeZh: 'WHERE k BETWEEN min AND max',
    probeEn: 'WHERE k BETWEEN min AND max',
    noteZh: '零额外 I/O，但均匀整型键仅剪掉 0.1% Shuffle。',
    noteEn: 'Zero extra I/O, but cuts only 0.1% on uniform keys.',
  },
  {
    key: 't1' as const,
    tabZh: 'Tier 1 · Semi-Join',
    tabEn: 'Tier 1 · Semi-Join',
    condZh: '≤ 2M 行 · 零误判',
    condEn: '≤ 2M rows · exact',
    buildZh: '写分桶 Parquet',
    buildEn: 'Write bucketed Parquet',
    coordZh: '压缩 DISTINCT key 单文件',
    coordEn: 'Compact DISTINCT key file',
    probeZh: 'SEMI JOIN read_parquet(keys)',
    probeEn: 'SEMI JOIN read_parquet(keys)',
    noteZh: '借壳触发 DuckDB 向量化下推，Q17 削减 99.86%。',
    noteEn: 'Triggers DuckDB native pushdown; Q17 shuffle -99.86%.',
  },
  {
    key: 't2' as const,
    tabZh: 'Tier 2 · Bloom',
    tabEn: 'Tier 2 · Bloom',
    condZh: '> 2M 行 · 误判 ≤ 65%',
    condEn: '> 2M rows · fp ≤ 65%',
    buildZh: 'NVMe 算 (w, bit_or(mask))',
    buildEn: 'Local (w, bit_or(mask))',
    coordZh: 'OR 合并；饱和自动熔断',
    coordEn: 'OR-merge; drop if saturated',
    probeZh: 'JOIN bloom WHERE (bits & mask) = mask',
    probeEn: 'JOIN bloom WHERE (bits & mask) = mask',
    noteZh: '纯 SQL 位运算覆盖大表，双道饱和熔断防 Q18/Q21 退化。',
    noteEn: 'Pure-SQL bitmask for large builds; guards skip Q18/Q21 saturation.',
  },
  {
    key: 'aqe' as const,
    tabZh: 'AQE · 广播',
    tabEn: 'AQE · Broadcast',
    condZh: 'Build ≤ 8 MiB',
    condEn: 'Build ≤ 8 MiB',
    buildZh: '提交精确字节数',
    buildEn: 'Commit exact bytes',
    coordZh: '升广播 + Probe 改 keep',
    coordEn: 'Broadcast + probe keep',
    probeZh: '跳过 16 路哈希重分区',
    probeEn: 'Skip 16-way hash shuffle',
    noteZh: '22 题触发 12 次，峰值 RSS 13.7 → 7.9 GiB（-42.1%）。',
    noteEn: 'Fired 12×; peak RSS 13.7 → 7.9 GiB (-42.1%).',
  },
])

const cur = computed(() => tiers.value.find((t) => t.key === active.value) ?? tiers.value[2])
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-ddz-rf-arch">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '过滤层级选择' : 'Filter tier selector'">
          <button
            v-for="t in tiers"
            :key="t.key"
            type="button"
            :aria-pressed="active === t.key"
            @click="active = t.key"
          >
            {{ isZh ? t.tabZh : t.tabEn }}
          </button>
        </div>
      </div>

      <svg
        viewBox="0 0 680 236"
        role="img"
        class="rf-arch-svg"
        :aria-label="
          isZh
            ? '纯 SQL 三层跨 Stage Runtime Filter 与 64-bit Blocked Bloom 位图切分架构图'
            : 'Architecture of pure-SQL three-tier cross-stage runtime filter and 64-bit blocked Bloom bit layout'
        "
      >
        <defs>
          <marker id="rf-arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--blog-fig-muted)" />
          </marker>
        </defs>

        <!-- Stage 1 -->
        <rect x="14" y="14" width="194" height="90" rx="8" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-blue)" stroke-width="1.5" />
        <text x="26" y="34" font-size="11" font-weight="700" fill="var(--blog-fig-blue)">
          {{ isZh ? '1. Build (16 节点)' : '1. Build (16 nodes)' }}
        </text>
        <text x="26" y="50" font-size="9.5" fill="var(--blog-fig-muted)">
          {{ isZh ? '先于 Probe 执行' : 'Runs before Probe' }}
        </text>
        <foreignObject x="24" y="58" width="174" height="42">
          <div xmlns="http://www.w3.org/1999/xhtml" class="rf-box-text">
            {{ isZh ? cur.buildZh : cur.buildEn }}
          </div>
        </foreignObject>

        <line x1="208" y1="59" x2="238" y2="59" stroke="var(--blog-fig-muted)" stroke-width="1.5" marker-end="url(#rf-arrow)" />

        <!-- Stage 2 -->
        <rect x="242" y="14" width="196" height="90" rx="8" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-orange)" stroke-width="1.5" />
        <text x="254" y="34" font-size="11" font-weight="700" fill="var(--blog-fig-orange)">
          {{ isZh ? '2. Coordinator' : '2. Coordinator' }}
        </text>
        <text x="254" y="50" font-size="9.5" fill="var(--blog-fig-muted)">
          {{ isZh ? cur.condZh : cur.condEn }}
        </text>
        <foreignObject x="252" y="58" width="176" height="42">
          <div xmlns="http://www.w3.org/1999/xhtml" class="rf-box-text">
            {{ isZh ? cur.coordZh : cur.coordEn }}
          </div>
        </foreignObject>

        <line x1="438" y1="59" x2="468" y2="59" stroke="var(--blog-fig-muted)" stroke-width="1.5" marker-end="url(#rf-arrow)" />

        <!-- Stage 3 -->
        <rect x="472" y="14" width="194" height="90" rx="8" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-green)" stroke-width="1.5" />
        <text x="484" y="34" font-size="11" font-weight="700" fill="var(--blog-fig-green)">
          {{ isZh ? '3. Probe (SQL 改写)' : '3. Probe (SQL Wrap)' }}
        </text>
        <text x="484" y="50" font-size="9.5" fill="var(--blog-fig-muted)">
          {{ isZh ? '写 S3 前裁剪' : 'Prune before S3 write' }}
        </text>
        <foreignObject x="482" y="58" width="174" height="42">
          <div xmlns="http://www.w3.org/1999/xhtml" class="rf-box-text">
            {{ isZh ? cur.probeZh : cur.probeEn }}
          </div>
        </foreignObject>

        <!-- Bottom: 64-bit Blocked Bloom Hash Layout -->
        <rect x="14" y="120" width="652" height="104" rx="8" fill="none" stroke="var(--blog-fig-line)" stroke-dasharray="4 3" />
        <text x="28" y="140" font-size="10.5" font-weight="700" class="bf-t-fg">
          64-bit Blocked Bloom · h = hash(keys)
        </text>

        <rect x="28" y="152" width="144" height="34" rx="4" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-line)" />
        <text x="100" y="167" text-anchor="middle" font-size="10" fill="var(--blog-fig-muted)">[63 .. 34]</text>
        <text x="100" y="180" text-anchor="middle" font-size="9" fill="var(--blog-fig-muted)">{{ isZh ? '保留' : 'unused' }}</text>

        <rect x="178" y="152" width="234" height="34" rx="4" fill="var(--blog-fig-blue)" fill-opacity="0.16" stroke="var(--blog-fig-blue)" />
        <text x="295" y="167" text-anchor="middle" font-size="10" font-weight="700" fill="var(--blog-fig-blue)">[33 .. 12] · 22 bits</text>
        <text x="295" y="180" text-anchor="middle" font-size="9.5" class="bf-t-fg">w = (h &gt;&gt; 12) &amp; 4,194,303</text>

        <rect x="418" y="152" width="114" height="34" rx="4" fill="var(--blog-fig-orange)" fill-opacity="0.16" stroke="var(--blog-fig-orange)" />
        <text x="475" y="167" text-anchor="middle" font-size="10" font-weight="700" fill="var(--blog-fig-orange)">[11 .. 6]</text>
        <text x="475" y="180" text-anchor="middle" font-size="9.5" class="bf-t-fg">bit2 = (h&gt;&gt;6) &amp; 63</text>

        <rect x="538" y="152" width="114" height="34" rx="4" fill="var(--blog-fig-green)" fill-opacity="0.16" stroke="var(--blog-fig-green)" />
        <text x="595" y="167" text-anchor="middle" font-size="10" font-weight="700" fill="var(--blog-fig-green)">[5 .. 0]</text>
        <text x="595" y="180" text-anchor="middle" font-size="9.5" class="bf-t-fg">bit1 = h &amp; 63</text>

        <text x="28" y="210" font-size="9.5" fill="var(--blog-fig-muted)">
          (w UINTEGER, bits UBIGINT) · 4M words = 268.4M bits (32 MiB raw) · skip if fill² &gt; 0.65
        </text>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <b>{{ isZh ? cur.tabZh : cur.tabEn }}</b>
        <span class="m"> — {{ isZh ? cur.noteZh : cur.noteEn }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.rf-arch-svg {
  width: 100%;
  height: auto;
  display: block;
}
.rf-box-text {
  font-size: 10.5px;
  line-height: 1.35;
  color: var(--vp-c-text-1);
  font-family: var(--vp-font-family-mono);
  word-break: break-word;
}
</style>
