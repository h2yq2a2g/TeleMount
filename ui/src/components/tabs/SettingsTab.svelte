<script lang="ts">
  import { onDestroy, onMount } from 'svelte';
  import { extractErrorMessage, fmt, getDictionary } from '../../lib/i18n';
  import {
    checkForUpdates,
    getSettings,
    installUpdate,
    pickFolder,
    saveSettings,
    validateProxy,
    validateStoragePath,
  } from '../../lib/ipc';
  import { pushToast } from '../../lib/ui.svelte';
  import type {
    AppSettings,
    Language,
    ProxyValidationResult,
    StorageValidationResult,
    ThemeMode,
    UpdateInfo,
  } from '../../lib/types';
  import Icon from '../Icon.svelte';

  let {
    lang,
    theme,
    updateInfo,
    syncPaused,
    onLangChange,
    onThemeChange,
    onUpdateInfo,
    onDirtyChange,
    onSettingsSaved,
  }: {
    lang: Language;
    theme: ThemeMode;
    updateInfo: UpdateInfo | null;
    syncPaused?: boolean;
    onLangChange: (lang: Language) => void;
    onThemeChange: (mode: ThemeMode) => void;
    onUpdateInfo: (info: UpdateInfo) => void;
    onDirtyChange?: (dirty: boolean) => void;
    onSettingsSaved: () => Promise<void>;
  } = $props();

  const t = $derived(getDictionary(lang));
  const GIB = 1024 * 1024 * 1024;
  const MIB = 1024 * 1024;

  let original = $state<AppSettings | null>(null);
  let draft = $state<AppSettings | null>(null);
  let proxyMode = $state<'none' | 'socks5'>('none');
  let proxyAddress = $state('');
  let proxyCheck = $state<ProxyValidationResult | null>(null);
  let syncRootCheck = $state<StorageValidationResult | null>(null);
  let dataDirCheck = $state<StorageValidationResult | null>(null);

  let advancedOpen = $state(false);
  let loading = $state(false);
  let saving = $state(false);
  let checkingUpdate = $state(false);
  let installingUpdate = $state(false);

  let destroyed = false;
  let syncRootCheckId = 0;
  let dataDirCheckId = 0;
  let syncRootTimer: number | null = null;
  let dataDirTimer: number | null = null;
  let lastPreviewLang: Language | null = null;

  function clampInt(raw: unknown, min: number, max: number, fallback: number): number {
    const n = typeof raw === 'number' ? raw : Number(raw);
    if (!Number.isFinite(n)) return fallback;
    return Math.min(max, Math.max(min, Math.round(n)));
  }

  function sanitizeDraftForSave(raw: AppSettings): AppSettings {
    const copy = structuredClone(raw);
    const cacheGib = clampInt(copy.cacheLimitBytes / GIB, 1, 2048, 10);
    copy.cacheLimitBytes = cacheGib * GIB;
    copy.upLimitKbps = clampInt(copy.upLimitKbps, 0, 10_000_000, 0);
    copy.downLimitKbps = clampInt(copy.downLimitKbps, 0, 10_000_000, 0);
    copy.uploadThreads = clampInt(copy.uploadThreads, 1, 16, 4);
    copy.vault.smallFileThresholdBytes =
      clampInt(copy.vault.smallFileThresholdBytes / MIB, 1, 512, 32) * MIB;
    copy.vault.packTargetBytes =
      clampInt(copy.vault.packTargetBytes / MIB, 16, 1900, 512) * MIB;
    copy.vault.packIdleSecs = clampInt(copy.vault.packIdleSecs, 1, 300, 15);
    copy.vault.largePartSizeBytes =
      clampInt(copy.vault.largePartSizeBytes / MIB, 64, 1900, 1024) * MIB;
    const ratioPct = clampInt(copy.vault.compactDeadRatio * 100, 10, 90, 40);
    copy.vault.compactDeadRatio = ratioPct / 100;
    copy.vault.readAheadBytes = clampInt(copy.vault.readAheadBytes / MIB, 1, 16, 4) * MIB;
    copy.vault.maxVersions = clampInt(copy.vault.maxVersions, 1, 100, 10);
    copy.vault.versionRetentionDays = clampInt(copy.vault.versionRetentionDays, 1, 3650, 30);
    copy.vault.trashRetentionDays = clampInt(copy.vault.trashRetentionDays, 1, 365, 30);
    copy.vault.snapshotKeepCount = clampInt(copy.vault.snapshotKeepCount, 1, 50, 5);
    copy.multiDeviceSyncIntervalSecs = clampInt(copy.multiDeviceSyncIntervalSecs, 10, 3600, 30);
    return copy;
  }

  const dirty = $derived.by(() => {
    if (!original || !draft) return false;
    return JSON.stringify(original) !== JSON.stringify(draft);
  });

  // Keep SettingsTab in sync when the user toggles language in the sidebar while on Settings.
  $effect(() => {
    const currentLang = lang;
    if (!original || !draft) return;
    if (lastPreviewLang === currentLang) {
      lastPreviewLang = null;
      return;
    }
    if (original.language !== currentLang) {
      const hadUnsavedLangEdit = draft.language !== original.language;
      original.language = currentLang;
      if (!hadUnsavedLangEdit) {
        draft.language = currentLang;
      }
    }
  });

  // Keep live tray/overview pause changes synchronized so Save never reverts syncPaused.
  $effect(() => {
    const livePaused = syncPaused;
    if (livePaused === undefined || !original || !draft) return;
    if (original.syncPaused !== livePaused) {
      original.syncPaused = livePaused;
      draft.syncPaused = livePaused;
    }
  });

  $effect(() => {
    onDirtyChange?.(dirty);
    return () => {
      onDirtyChange?.(false);
    };
  });

  onDestroy(() => {
    destroyed = true;
    syncRootCheckId += 1;
    dataDirCheckId += 1;
    if (syncRootTimer !== null) window.clearTimeout(syncRootTimer);
    if (dataDirTimer !== null) window.clearTimeout(dataDirTimer);
    // Revert any unsaved language dropdown preview when leaving SettingsTab.
    if (original && draft && draft.language !== original.language) {
      onLangChange(original.language);
    }
  });

  function syncProxyFieldsFromUrl(url: string | null) {
    if (!url) {
      proxyMode = 'none';
      proxyAddress = '';
      return;
    }
    proxyMode = 'socks5';
    proxyAddress = url;
  }

  function applyProxyDraft() {
    if (!draft) return;
    if (proxyMode === 'none') {
      draft.proxyUrl = null;
      proxyCheck = null;
    } else {
      draft.proxyUrl = proxyAddress.trim() || null;
    }
  }

  async function runSyncRootValidation(path: string) {
    const reqId = ++syncRootCheckId;
    const trimmed = path.trim();
    if (!trimmed) {
      syncRootCheck = null;
      return;
    }
    const res = await validateStoragePath(trimmed).catch(() => null);
    if (destroyed || reqId !== syncRootCheckId || (draft?.syncRoot.trim() ?? '') !== trimmed) {
      return;
    }
    syncRootCheck = res;
  }

  async function runDataDirValidation(path: string) {
    const reqId = ++dataDirCheckId;
    const trimmed = path.trim();
    if (!trimmed) {
      dataDirCheck = null;
      return;
    }
    const res = await validateStoragePath(trimmed).catch(() => null);
    if (destroyed || reqId !== dataDirCheckId || (draft?.dataDir.trim() ?? '') !== trimmed) {
      return;
    }
    dataDirCheck = res;
  }

  function scheduleSyncRootValidation() {
    syncRootCheckId += 1;
    syncRootCheck = null;
    if (syncRootTimer !== null) window.clearTimeout(syncRootTimer);
    const value = draft?.syncRoot ?? '';
    syncRootTimer = window.setTimeout(() => void runSyncRootValidation(value), 300);
  }

  function scheduleDataDirValidation() {
    dataDirCheckId += 1;
    dataDirCheck = null;
    if (dataDirTimer !== null) window.clearTimeout(dataDirTimer);
    const value = draft?.dataDir ?? '';
    dataDirTimer = window.setTimeout(() => void runDataDirValidation(value), 300);
  }

  onMount(async () => {
    loading = true;
    try {
      const s = await getSettings();
      if (destroyed) return;
      original = structuredClone(s);
      draft = structuredClone(s);
      syncProxyFieldsFromUrl(s.proxyUrl);
      await Promise.all([runSyncRootValidation(s.syncRoot), runDataDirValidation(s.dataDir)]);
    } catch (err) {
      if (destroyed) return;
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      if (!destroyed) loading = false;
    }
  });

  async function browseSyncRoot() {
    if (!draft) return;
    const picked = await pickFolder({
      title: t.settings.syncRootLabel,
      defaultPath: draft.syncRoot || undefined,
    });
    if (!picked || destroyed || !draft) return;
    draft.syncRoot = picked;
    await runSyncRootValidation(picked);
  }

  async function browseDataDir() {
    if (!draft) return;
    const picked = await pickFolder({
      title: t.settings.dataDirLabel,
      defaultPath: draft.dataDir || undefined,
    });
    if (!picked || destroyed || !draft) return;
    draft.dataDir = picked;
    await runDataDirValidation(picked);
  }

  async function handleValidateProxy() {
    applyProxyDraft();
    try {
      proxyCheck = await validateProxy(draft?.proxyUrl ?? null);
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    }
  }

  async function handleCheckUpdates() {
    checkingUpdate = true;
    try {
      const info = await checkForUpdates();
      onUpdateInfo(info);
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      checkingUpdate = false;
    }
  }

  async function handleInstallUpdate() {
    installingUpdate = true;
    try {
      await installUpdate();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      installingUpdate = false;
    }
  }

  async function handleSave() {
    if (!draft) return;
    applyProxyDraft();
    const sanitized = sanitizeDraftForSave(draft);
    draft = structuredClone(sanitized);
    saving = true;
    try {
      const saved = await saveSettings(sanitized);
      original = structuredClone(saved);
      draft = structuredClone(saved);
      syncProxyFieldsFromUrl(saved.proxyUrl);
      if (saved.language !== lang) {
        lastPreviewLang = saved.language;
        onLangChange(saved.language);
      }
      pushToast(t.settings.savedToast, 'success');
      await onSettingsSaved();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      saving = false;
    }
  }

  function handleRevert() {
    if (!original) return;
    const prevLang = original.language;
    draft = structuredClone(original);
    syncProxyFieldsFromUrl(original.proxyUrl);
    proxyCheck = null;
    if (prevLang !== lang) {
      lastPreviewLang = prevLang;
      onLangChange(prevLang);
    }
    void Promise.all([
      runSyncRootValidation(original.syncRoot),
      runDataDirValidation(original.dataDir),
    ]);
  }
</script>

<div class="space-y-4 pb-6 tm-fade-in">
  <h1 class="text-xl font-semibold tracking-tight">{t.settings.title}</h1>

  {#if loading || !draft}
    <div class="tm-surface rounded-2xl p-8 text-center text-xs" style="color: var(--tm-text-muted);">
      {t.common.loading}
    </div>
  {:else}
    <!-- Basic Settings -->
    <section class="tm-surface rounded-2xl p-5 space-y-5">
      <h2 class="text-[14px] font-semibold">{t.settings.basicTitle}</h2>

      <!-- Storage Paths -->
      <div class="grid grid-cols-1 md:grid-cols-2 gap-4">
        <div class="space-y-1">
          <div class="flex items-center justify-between">
            <label for="set-sync-root" class="text-xs font-medium" style="color: var(--tm-text-secondary);">
              {t.settings.syncRootLabel}
            </label>
            {#if syncRootCheck}
              <span
                class="rounded px-1.5 py-0.5 text-[11px] font-medium {syncRootCheck.isNtfs
                  ? 'bg-emerald-500/12 text-emerald-700 dark:text-emerald-300'
                  : 'bg-amber-500/20 text-amber-800 dark:text-amber-300'}"
              >
                {syncRootCheck.isNtfs ? t.settings.ntfsBadge : t.settings.nonNtfsBadge}
              </span>
            {/if}
          </div>
          <div class="flex gap-2">
            <input
              id="set-sync-root"
              class="tm-input text-[13px]"
              bind:value={draft.syncRoot}
              oninput={scheduleSyncRootValidation}
              onblur={() => {
                if (syncRootTimer !== null) window.clearTimeout(syncRootTimer);
                if (draft) void runSyncRootValidation(draft.syncRoot);
              }}
            />
            <button type="button" class="tm-btn tm-btn-secondary" onclick={browseSyncRoot}>
              {t.common.browse}
            </button>
          </div>
        </div>

        <div class="space-y-1">
          <div class="flex items-center justify-between">
            <label for="set-data-dir" class="text-xs font-medium" style="color: var(--tm-text-secondary);">
              {t.settings.dataDirLabel}
            </label>
            {#if dataDirCheck && dataDirCheck.fileSystem}
              <span
                class="rounded px-1.5 py-0.5 text-[11px] font-medium {dataDirCheck.isNtfs
                  ? 'bg-emerald-500/12 text-emerald-700 dark:text-emerald-300'
                  : 'bg-amber-500/20 text-amber-800 dark:text-amber-300'}"
              >
                {dataDirCheck.fileSystem}
              </span>
            {/if}
          </div>
          <div class="flex gap-2">
            <input
              id="set-data-dir"
              class="tm-input text-[13px]"
              bind:value={draft.dataDir}
              oninput={scheduleDataDirValidation}
              onblur={() => {
                if (dataDirTimer !== null) window.clearTimeout(dataDirTimer);
                if (draft) void runDataDirValidation(draft.dataDir);
              }}
            />
            <button type="button" class="tm-btn tm-btn-secondary" onclick={browseDataDir}>
              {t.common.browse}
            </button>
          </div>
        </div>
      </div>

      <!-- Cache limit & Device Name -->
      <div class="grid grid-cols-1 sm:grid-cols-2 md:grid-cols-4 gap-4">
        <label class="block space-y-1">
          <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
            {t.settings.cacheLimitLabel}
          </span>
          <input
            type="number"
            min="1"
            max="2048"
            class="tm-input tabular-nums"
            value={Math.max(1, Math.round(draft.cacheLimitBytes / GIB))}
            oninput={(e) => {
              if (!draft) return;
              const v = Math.max(1, Number(e.currentTarget.value) || 1);
              draft.cacheLimitBytes = v * GIB;
            }}
          />
        </label>

        <label class="block space-y-1">
          <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
            {t.settings.deviceNameLabel}
          </span>
          <input class="tm-input" bind:value={draft.deviceName} />
        </label>

        <label class="block space-y-1">
          <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
            {t.settings.languageLabel}
          </span>
          <select
            class="tm-input cursor-pointer"
            value={draft.language}
            onchange={(e) => {
              const next = e.currentTarget.value as Language;
              if (draft) draft.language = next;
              lastPreviewLang = next;
              onLangChange(next);
            }}
          >
            <option value="en">English</option>
            <option value="vi">Tiếng Việt</option>
          </select>
        </label>

        <label class="block space-y-1">
          <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
            {t.settings.themeLabel}
          </span>
          <select
            class="tm-input cursor-pointer"
            value={theme}
            onchange={(e) => onThemeChange(e.currentTarget.value as ThemeMode)}
          >
            <option value="auto">{t.sidebar.themeAuto}</option>
            <option value="light">{t.sidebar.themeLight}</option>
            <option value="dark">{t.sidebar.themeDark}</option>
          </select>
        </label>
      </div>

      <!-- Startup & Updates -->
      <div class="pt-3 border-t space-y-3">
        <div class="flex items-center justify-between gap-4">
          <div>
            <div class="text-[13px] font-medium">{t.settings.autostartLabel}</div>
            <div class="text-xs" style="color: var(--tm-text-muted);">{t.settings.autostartDesc}</div>
          </div>
          <button
            type="button"
            role="switch"
            aria-checked={draft.autostart}
            aria-label={t.settings.autostartLabel}
            onclick={() => {
              if (draft) draft.autostart = !draft.autostart;
            }}
            class="relative w-10 h-5.5 rounded-full shrink-0 cursor-pointer transition-colors {draft.autostart
              ? 'bg-sky-500'
              : 'bg-slate-300 dark:bg-slate-700'}"
          >
            <span
              class="absolute top-0.5 left-0.5 w-4.5 h-4.5 rounded-full bg-white shadow-xs transition-transform {draft.autostart
                ? 'translate-x-4.5'
                : 'translate-x-0'}"
            ></span>
          </button>
        </div>

        <div class="flex items-center justify-between gap-4 flex-wrap">
          <div>
            <div class="text-[13px] font-medium">{t.settings.autoUpdateLabel}</div>
            <div class="text-xs" style="color: var(--tm-text-muted);">{t.settings.autoUpdateDesc}</div>
          </div>
          <div class="flex items-center gap-3">
            <button
              type="button"
              class="tm-btn tm-btn-secondary !py-1.5"
              disabled={checkingUpdate}
              onclick={handleCheckUpdates}
            >
              <Icon name="refresh" size={13} class={checkingUpdate ? 'animate-spin' : ''} />
              <span>{t.settings.checkUpdates}</span>
            </button>
            <button
              type="button"
              role="switch"
              aria-checked={draft.autoUpdate}
              aria-label={t.settings.autoUpdateLabel}
              onclick={() => {
                if (draft) draft.autoUpdate = !draft.autoUpdate;
              }}
              class="relative w-10 h-5.5 rounded-full shrink-0 cursor-pointer transition-colors {draft.autoUpdate
                ? 'bg-sky-500'
                : 'bg-slate-300 dark:bg-slate-700'}"
            >
              <span
                class="absolute top-0.5 left-0.5 w-4.5 h-4.5 rounded-full bg-white shadow-xs transition-transform {draft.autoUpdate
                  ? 'translate-x-4.5'
                  : 'translate-x-0'}"
              ></span>
            </button>
          </div>
        </div>

        {#if updateInfo}
          <div
            class="rounded-xl border px-3.5 py-2.5 flex items-center justify-between gap-3 text-xs {updateInfo.error
              ? 'border-rose-300/70 bg-rose-50 text-rose-800 dark:border-rose-800/80 dark:bg-rose-950/60 dark:text-rose-200'
              : updateInfo.configured === false
                ? 'border-amber-400/50 bg-amber-50/70 text-amber-900 dark:border-amber-800/80 dark:bg-amber-950/35 dark:text-amber-200'
                : updateInfo.updateAvailable
                  ? 'border-sky-500/35 bg-sky-500/10'
                  : 'tm-subtle'}"
          >
            <span class="tabular-nums break-words">
              {#if updateInfo.error}
                {fmt(t.settings.updaterError, { error: updateInfo.error })}
              {:else if updateInfo.configured === false}
                {t.settings.updaterNotConfigured}
              {:else if updateInfo.updateAvailable}
                {fmt(t.settings.updateAvailable, { version: updateInfo.latestVersion ?? '' })}
              {:else}
                {fmt(t.settings.upToDate, { version: updateInfo.currentVersion })}
              {/if}
            </span>
            {#if !updateInfo.error && updateInfo.configured !== false && updateInfo.updateAvailable}
              <button
                type="button"
                class="tm-btn tm-btn-primary !py-1 !px-2.5 text-xs shrink-0"
                disabled={installingUpdate}
                onclick={handleInstallUpdate}
              >
                {installingUpdate ? t.common.installing : t.common.installNow}
              </button>
            {/if}
          </div>
        {/if}
      </div>

      <!-- Bandwidth Limits -->
      <div class="pt-3 border-t space-y-3">
        <h3 class="text-[13px] font-semibold">{t.settings.bandwidthTitle}</h3>
        <div class="grid grid-cols-1 sm:grid-cols-2 gap-4">
          <label class="block space-y-1">
            <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
              {t.settings.upLimitLabel}
            </span>
            <input
              type="number"
              min="0"
              step="128"
              class="tm-input tabular-nums"
              bind:value={draft.upLimitKbps}
            />
          </label>
          <label class="block space-y-1">
            <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
              {t.settings.downLimitLabel}
            </span>
            <input
              type="number"
              min="0"
              step="128"
              class="tm-input tabular-nums"
              bind:value={draft.downLimitKbps}
            />
          </label>
        </div>
      </div>

      <!-- Network Proxy -->
      <div class="pt-3 border-t space-y-3">
        <h3 class="text-[13px] font-semibold">{t.settings.proxyTitle}</h3>
        <div class="grid grid-cols-1 sm:grid-cols-3 gap-3 items-end">
          <label class="block space-y-1">
            <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
              {t.settings.proxyModeLabel}
            </span>
            <select
              class="tm-input cursor-pointer"
              value={proxyMode}
              onchange={(e) => {
                proxyMode = e.currentTarget.value as 'none' | 'socks5';
                if (proxyMode === 'socks5' && !proxyAddress) proxyAddress = 'socks5://127.0.0.1:1080';
                applyProxyDraft();
              }}
            >
              <option value="none">{t.settings.proxyNone}</option>
              <option value="socks5">{t.settings.proxySocks5}</option>
            </select>
          </label>
          <div class="sm:col-span-2 flex gap-2 items-end">
            <label class="block space-y-1 flex-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.proxyUrlLabel}
              </span>
              <input
                class="tm-input font-mono text-xs"
                disabled={proxyMode === 'none'}
                placeholder={t.settings.proxyPlaceholder}
                bind:value={proxyAddress}
                oninput={applyProxyDraft}
              />
            </label>
            <button
              type="button"
              class="tm-btn tm-btn-secondary h-[36px]"
              disabled={proxyMode === 'none'}
              onclick={handleValidateProxy}
            >
              {t.settings.validateProxy}
            </button>
          </div>
        </div>
        <p class="text-xs" style="color: var(--tm-text-muted);">
          {t.settings.proxySocks5OnlyHint}
        </p>
        {#if proxyCheck}
          <div
            class="text-xs {proxyCheck.valid
              ? 'text-emerald-600 dark:text-emerald-400'
              : 'text-rose-600 dark:text-rose-400'}"
          >
            {proxyCheck.valid ? `OK (${proxyCheck.scheme ?? 'direct'})` : proxyCheck.message}
          </div>
        {/if}
      </div>
    </section>

    <!-- Collapsible Advanced Accordion -->
    <section class="tm-surface rounded-2xl overflow-hidden">
      <button
        type="button"
        class="w-full px-5 py-4 flex items-center justify-between gap-3 text-left cursor-pointer hover:bg-slate-500/4 transition-colors"
        aria-expanded={advancedOpen}
        onclick={() => (advancedOpen = !advancedOpen)}
      >
        <div>
          <h2 class="text-[14px] font-semibold">{t.settings.advancedTitle}</h2>
          <p class="text-xs mt-0.5" style="color: var(--tm-text-muted);">{t.settings.advancedDesc}</p>
        </div>
        <Icon
          name={advancedOpen ? 'chevronDown' : 'chevronRight'}
          size={16}
          class="opacity-70"
        />
      </button>

      {#if advancedOpen}
        <div class="px-5 pb-5 pt-2 border-t space-y-4 tm-fade-in">
          <div class="grid grid-cols-1 sm:grid-cols-2 md:grid-cols-3 gap-4">
            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.smallFileLabel}
              </span>
              <input
                type="number"
                min="1"
                max="512"
                class="tm-input tabular-nums"
                value={Math.max(1, Math.round(draft.vault.smallFileThresholdBytes / MIB))}
                oninput={(e) => {
                  if (!draft) return;
                  draft.vault.smallFileThresholdBytes = Math.max(1, Number(e.currentTarget.value) || 32) * MIB;
                }}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.packTargetLabel}
              </span>
              <input
                type="number"
                min="16"
                max="1900"
                class="tm-input tabular-nums"
                value={Math.max(16, Math.round(draft.vault.packTargetBytes / MIB))}
                oninput={(e) => {
                  if (!draft) return;
                  draft.vault.packTargetBytes = Math.max(16, Number(e.currentTarget.value) || 512) * MIB;
                }}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.packIdleLabel}
              </span>
              <input
                type="number"
                min="1"
                max="300"
                class="tm-input tabular-nums"
                bind:value={draft.vault.packIdleSecs}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.largePartLabel}
              </span>
              <input
                type="number"
                min="64"
                max="1900"
                class="tm-input tabular-nums"
                value={Math.max(64, Math.round(draft.vault.largePartSizeBytes / MIB))}
                oninput={(e) => {
                  if (!draft) return;
                  draft.vault.largePartSizeBytes = Math.max(64, Number(e.currentTarget.value) || 1024) * MIB;
                }}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.compactRatioLabel}
              </span>
              <input
                type="number"
                min="10"
                max="90"
                class="tm-input tabular-nums"
                value={Math.round(draft.vault.compactDeadRatio * 100)}
                oninput={(e) => {
                  if (!draft) return;
                  const pct = Math.min(90, Math.max(10, Number(e.currentTarget.value) || 40));
                  draft.vault.compactDeadRatio = pct / 100;
                }}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.readAheadLabel}
              </span>
              <input
                type="number"
                min="1"
                max="16"
                class="tm-input tabular-nums"
                value={Math.max(1, Math.round(draft.vault.readAheadBytes / MIB))}
                oninput={(e) => {
                  if (!draft) return;
                  draft.vault.readAheadBytes = Math.max(1, Number(e.currentTarget.value) || 4) * MIB;
                }}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.uploadThreadsLabel}
              </span>
              <input
                type="number"
                min="1"
                max="16"
                class="tm-input tabular-nums"
                bind:value={draft.uploadThreads}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.maxVersionsLabel}
              </span>
              <input
                type="number"
                min="1"
                max="100"
                class="tm-input tabular-nums"
                bind:value={draft.vault.maxVersions}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.versionRetentionLabel}
              </span>
              <input
                type="number"
                min="1"
                max="3650"
                class="tm-input tabular-nums"
                bind:value={draft.vault.versionRetentionDays}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.trashRetentionLabel}
              </span>
              <input
                type="number"
                min="1"
                max="365"
                class="tm-input tabular-nums"
                bind:value={draft.vault.trashRetentionDays}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.snapshotKeepLabel}
              </span>
              <input
                type="number"
                min="1"
                max="50"
                class="tm-input tabular-nums"
                bind:value={draft.vault.snapshotKeepCount}
              />
            </label>

            <label class="block space-y-1">
              <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                {t.settings.multiDeviceIntervalLabel}
              </span>
              <input
                type="number"
                min="10"
                max="3600"
                class="tm-input tabular-nums"
                disabled={!draft.multiDeviceSyncEnabled}
                bind:value={draft.multiDeviceSyncIntervalSecs}
              />
            </label>
          </div>

          <div class="pt-2 border-t flex items-center justify-between gap-4">
            <div>
              <div class="text-[13px] font-medium">{t.settings.multiDeviceEnabledLabel}</div>
              <div class="text-xs" style="color: var(--tm-text-muted);">
                {t.settings.multiDeviceEnabledDesc}
              </div>
            </div>
            <button
              type="button"
              role="switch"
              aria-checked={draft.multiDeviceSyncEnabled}
              aria-label={t.settings.multiDeviceEnabledLabel}
              onclick={() => {
                if (draft) draft.multiDeviceSyncEnabled = !draft.multiDeviceSyncEnabled;
              }}
              class="relative w-10 h-5.5 rounded-full shrink-0 cursor-pointer transition-colors {draft.multiDeviceSyncEnabled
                ? 'bg-sky-500'
                : 'bg-slate-300 dark:bg-slate-700'}"
            >
              <span
                class="absolute top-0.5 left-0.5 w-4.5 h-4.5 rounded-full bg-white shadow-xs transition-transform {draft.multiDeviceSyncEnabled
                  ? 'translate-x-4.5'
                  : 'translate-x-0'}"
              ></span>
            </button>
          </div>
        </div>
      {/if}
    </section>

    <!-- Sticky Save Bar when dirty (anchored inside <main>) -->
    {#if dirty}
      <div class="sticky bottom-4 z-30 flex justify-center pointer-events-none tm-modal-pop">
        <div
          class="pointer-events-auto tm-surface rounded-xl px-4 py-2.5 flex items-center gap-4 shadow-xl"
          style="box-shadow: var(--tm-shadow-modal);"
        >
          <span class="text-[13px] font-medium">{t.settings.unsavedChanges}</span>
          <div class="flex items-center gap-2">
            <button type="button" class="tm-btn tm-btn-ghost !py-1.5" onclick={handleRevert}>
              {t.common.revert}
            </button>
            <button
              type="button"
              class="tm-btn tm-btn-primary !py-1.5"
              disabled={saving}
              onclick={handleSave}
            >
              {saving ? t.common.saving : t.common.save}
            </button>
          </div>
        </div>
      </div>
    {/if}
  {/if}
</div>
