<script setup lang="ts">
import { dataSymbol, useData, useRoute } from 'vitepress'
import { computed, provide, ref } from 'vue'
import DefaultTheme from 'vitepress/theme-without-fonts'
import BrandTitle from './components/BrandTitle.vue'
import PaletteSwitch from './components/PaletteSwitch.vue'
import MorePosts from './components/MorePosts.vue'
import PostHeader from './components/PostHeader.vue'
import { defaultPalette, type Palette } from './palette'

const palette = ref<Palette>(defaultPalette)
const route = useRoute()
const data = useData()
const { lang, frontmatter, theme } = data

// Fall back to the other locale's home when this page has no translation.
provide(dataSymbol, {
  ...data,
  theme: computed(() => ({ ...theme.value, i18nRouting: !!frontmatter.value.hasTranslation })),
})

const isBlogPost = computed(() => /^\/(zh\/)?blog\/2/.test(route.path))
const blogLang = computed(() =>
  lang.value === 'zh-CN' || route.path.startsWith('/zh/') ? 'zh' : 'en',
)
</script>

<template>
  <DefaultTheme.Layout
    :class="{ 'is-blog-post': isBlogPost }"
    :data-blog-post="isBlogPost ? 'true' : undefined"
    :data-blog-lang="isBlogPost ? blogLang : undefined"
  >
    <template #layout-top>
      <div class="construction-banner" role="status">
        <span class="construction-led" aria-hidden="true" />
        <span class="construction-badge">WIP · BUILDING FAST</span>
        <span v-if="blogLang === 'zh'" class="construction-copy">
          <strong>高速施工中</strong><span class="construction-detail">：GooseDB 正处于高频迭代阶段，<strong>尚未达到生产可用状态</strong>，接口与内部实现随时可能变更，请勿直接用于生产环境。</span>
        </span>
        <span v-else class="construction-copy">
          <strong>Under Ultra-Fast Construction</strong><span class="construction-detail">: GooseDB is evolving rapidly and is <strong>not production-ready yet</strong>. Evaluate in non-production environments only.</span>
        </span>
      </div>
    </template>
    <template #nav-bar-title-before>
      <BrandTitle />
    </template>
    <template #nav-bar-content-after>
      <PaletteSwitch v-model="palette" class="palette-desktop" />
    </template>
    <template #nav-screen-content-after>
      <PaletteSwitch v-model="palette" class="palette-mobile" />
    </template>
    <template #doc-before>
      <PostHeader />
    </template>
    <template #doc-footer-before>
      <MorePosts v-if="isBlogPost" />
    </template>
  </DefaultTheme.Layout>
</template>

<style>
:root {
  --vp-layout-top-height: 38px;
}

@media (max-width: 768px) {
  :root {
    --vp-layout-top-height: 40px;
  }

  .construction-banner {
    padding: 4px 10px;
    font-size: 11.5px;
    gap: 6px;
  }

  .construction-detail {
    display: none;
  }
}

.construction-banner {
  position: fixed;
  top: 0;
  left: 0;
  right: 0;
  z-index: 40;
  min-height: var(--vp-layout-top-height);
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 8px;
  padding: 5px 14px;
  background: var(--gl-surface-alt, #F2F0EA);
  border-top: 2px solid var(--gl-beak, #FF5C00);
  border-bottom: 1px solid var(--gl-hairline, #E4E1D9);
  color: var(--gl-ink-2, #4A4E59);
  font-size: 12.5px;
  line-height: 1.35;
  text-align: center;
}

.construction-banner strong {
  color: var(--gl-ink, #111318);
  font-weight: 600;
}

.dark .construction-banner {
  background: var(--gl-surface, #14161B);
  border-bottom-color: var(--gl-hairline, #232732);
  color: var(--gl-ink-2, #A6ADBB);
}

.dark .construction-banner strong {
  color: var(--gl-ink, #F2F3F5);
}

.construction-led {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--gl-beak, #FF5C00);
  box-shadow: 0 0 6px rgba(255, 92, 0, 0.55);
  flex-shrink: 0;
}

.construction-badge {
  display: inline-block;
  padding: 1px 6px;
  border-radius: 3px;
  background: var(--gl-accent-soft, rgba(217, 83, 38, 0.11));
  border: 1px solid var(--gl-accent, #D95326);
  color: var(--gl-accent, #D95326);
  font-family: var(--gl-font-mono, monospace);
  font-weight: 700;
  font-size: 10.5px;
  letter-spacing: 0.06em;
  flex-shrink: 0;
}
</style>
