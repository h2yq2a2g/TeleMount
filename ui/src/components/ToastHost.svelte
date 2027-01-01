<script lang="ts">
  import { dismissToast, toasts } from '../lib/ui.svelte';
  import Icon from './Icon.svelte';

  let {
    dismissLabel = 'Dismiss',
    bottomOffset = false,
  }: {
    dismissLabel?: string;
    bottomOffset?: boolean;
  } = $props();
</script>

{#if toasts.length > 0}
  <div
    class="fixed right-4 z-[60] flex flex-col gap-2 max-w-sm w-full pointer-events-none transition-[bottom] duration-150 {bottomOffset
      ? 'bottom-20'
      : 'bottom-4'}"
    aria-live="polite"
  >
    {#each toasts as toast (toast.id)}
      <div
        class="pointer-events-auto tm-modal-pop flex items-start gap-2.5 rounded-xl border px-3.5 py-2.5 text-[13px] shadow-lg {toast.tone === 'success'
          ? 'bg-emerald-50 border-emerald-200 text-emerald-950 dark:bg-emerald-950/90 dark:border-emerald-800 dark:text-emerald-100'
          : toast.tone === 'warning'
            ? 'bg-amber-50 border-amber-200 text-amber-950 dark:bg-amber-950/90 dark:border-amber-800 dark:text-amber-100'
            : toast.tone === 'error'
              ? 'bg-rose-50 border-rose-200 text-rose-950 dark:bg-rose-950/90 dark:border-rose-800 dark:text-rose-100'
              : 'bg-white border-slate-200 text-slate-900 dark:bg-slate-900/95 dark:border-slate-700 dark:text-slate-100'}"
      >
        <div class="mt-0.5">
          {#if toast.tone === 'success'}
            <Icon name="check" size={15} class="text-emerald-600 dark:text-emerald-400" />
          {:else if toast.tone === 'warning'}
            <Icon name="warning" size={15} class="text-amber-600 dark:text-amber-400" />
          {:else if toast.tone === 'error'}
            <Icon name="error" size={15} class="text-rose-600 dark:text-rose-400" />
          {:else}
            <Icon name="info" size={15} class="text-sky-600 dark:text-sky-400" />
          {/if}
        </div>
        <div class="flex-1 leading-snug">{toast.message}</div>
        <button
          type="button"
          class="opacity-65 hover:opacity-100 cursor-pointer p-0.5"
          aria-label={dismissLabel}
          onclick={() => dismissToast(toast.id)}
        >
          <Icon name="close" size={14} />
        </button>
      </div>
    {/each}
  </div>
{/if}
