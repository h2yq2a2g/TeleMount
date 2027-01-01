<script lang="ts">
  import type { Snippet } from 'svelte';
  import Icon from './Icon.svelte';

  let {
    open,
    title,
    subtitle = '',
    maxWidth = 'max-w-lg',
    closeLabel = 'Close',
    onClose,
    children,
    footer,
  }: {
    open: boolean;
    title: string;
    subtitle?: string;
    maxWidth?: string;
    closeLabel?: string;
    onClose: () => void;
    children: Snippet;
    footer?: Snippet;
  } = $props();

  function onKeydown(e: KeyboardEvent) {
    if (open && e.key === 'Escape') {
      e.stopPropagation();
      onClose();
    }
  }
</script>

<svelte:window onkeydown={onKeydown} />

{#if open}
  <div
    class="fixed inset-0 z-50 flex items-center justify-center p-4 bg-slate-950/45 dark:bg-slate-950/65 backdrop-blur-[2px]"
    role="presentation"
    onclick={(e) => {
      if (e.target === e.currentTarget) onClose();
    }}
  >
    <div
      class="tm-surface tm-modal-pop w-full {maxWidth} rounded-2xl overflow-hidden flex flex-col max-h-[90vh]"
      role="dialog"
      aria-modal="true"
      aria-label={title}
      style="box-shadow: var(--tm-shadow-modal);"
    >
      <div class="flex items-start justify-between gap-3 px-5 py-4 border-b">
        <div class="min-w-0">
          <h2 class="text-[15px] font-semibold tracking-tight">{title}</h2>
          {#if subtitle}
            <p class="mt-0.5 text-xs" style="color: var(--tm-text-muted);">{subtitle}</p>
          {/if}
        </div>
        <button
          type="button"
          class="tm-btn tm-btn-ghost !p-1.5 -mr-1.5 -mt-1"
          aria-label={closeLabel}
          onclick={onClose}
        >
          <Icon name="close" size={16} />
        </button>
      </div>

      <div class="px-5 py-4 overflow-y-auto flex-1">
        {@render children()}
      </div>

      {#if footer}
        <div
          class="px-5 py-3.5 border-t flex items-center justify-end gap-2"
          style="background-color: var(--tm-bg-subtle);"
        >
          {@render footer()}
        </div>
      {/if}
    </div>
  </div>
{/if}
