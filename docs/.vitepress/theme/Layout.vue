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
        <span class="construction-badge">WIP</span>
        <span v-if="blogLang === 'zh'">
          <strong>高速施工中（Under Ultra-Fast Construction）</strong>：GooseDB 正处于高频迭代阶段，<strong>尚未达到生产可用状态</strong>，接口与内部实现随时可能变更，请勿直接用于生产环境。
        </span>
        <span v-else>
          <strong>Under Ultra-Fast Construction</strong>: GooseDB is evolving rapidly and is <strong>not production-ready yet</strong>. APIs, formats, and internals may change without notice — evaluate in non-production environments only.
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
    --vp-layout-top-height: 58px;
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
  padding: 6px 14px;
  background: #fef3c7;
  border-bottom: 1px solid #f59e0b;
  color: #78350f;
  font-size: 13px;
  line-height: 1.35;
  text-align: center;
}

.dark .construction-banner {
  background: #3b2408;
  border-bottom-color: #b45309;
  color: #fde68a;
}

.construction-badge {
  display: inline-block;
  padding: 1px 6px;
  border-radius: 4px;
  background: #d97706;
  color: #ffffff;
  font-weight: 700;
  font-size: 11px;
  letter-spacing: 0.04em;
  flex-shrink: 0;
}
</style>
