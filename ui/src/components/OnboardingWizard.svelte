<script lang="ts">
  import { onDestroy, onMount } from 'svelte';
  import { extractErrorMessage, fmt, formatBytes, formatTimestamp, getDictionary } from '../lib/i18n';
  import {
    generateVaultPassphrase,
    initNewVault,
    isTauriRuntime,
    listChannelSnapshots,
    listDrives,
    pickFolder,
    pickSavePath,
    restoreVaultFromSnapshot,
    saveRecoveryKeyFile,
    saveStorageConfig,
    suggestStoragePaths,
    validateStoragePath,
  } from '../lib/ipc';
  import { nextTheme, pushToast } from '../lib/ui.svelte';
  import type {
    BackupSnapshotInfo,
    DriveInfo,
    Language,
    OnboardingState,
    StorageValidationResult,
    ThemeMode,
  } from '../lib/types';
  import BrandLogo from './BrandLogo.svelte';
  import Icon from './Icon.svelte';
  import TelegramAuthFlow from './TelegramAuthFlow.svelte';

  let {
    initialState,
    lang,
    theme,
    onLangChange,
    onThemeChange,
    onComplete,
  }: {
    initialState: OnboardingState;
    lang: Language;
    theme: ThemeMode;
    onLangChange: (lang: Language) => void;
    onThemeChange: (mode: ThemeMode) => void;
    onComplete: (next: OnboardingState) => void;
  } = $props();

  const t = $derived(getDictionary(lang));
  const GIB = 1024 * 1024 * 1024;

  let step = $state<'storage' | 'telegram' | 'vault'>('storage');

  // Step 1: Storage
  let drives = $state<DriveInfo[]>([]);
  let syncRoot = $state('');
  let dataDir = $state('');
  let cacheLimitGib = $state(10);
  let syncRootCheck = $state<StorageValidationResult | null>(null);
  let dataDirCheck = $state<StorageValidationResult | null>(null);
  let storageBusy = $state(false);
  let storageError = $state<string | null>(null);

  // Step 2: Telegram
  let telegramConnected = $state(false);

  // Step 3: Vault key
  let vaultTab = $state<'create' | 'restore'>('create');
  let vaultTabTouched = $state(false);
  let passphraseTouched = $state(false);
  let snapshots = $state<BackupSnapshotInfo[]>([]);
  let snapshotsLoading = $state(false);
  let snapshotsError = $state<string | null>(null);
  let selectedSnapshotMsgId = $state<number | null>(null);
  let passphrase = $state('');
  let restorePassphrase = $state('');
  let showPassphrase = $state(false);
  let savedKeyConfirmed = $state(false);
  let copied = $state(false);
  let vaultBusy = $state(false);
  let vaultError = $state<string | null>(null);

  let destroyed = false;
  let syncRootCheckReqId = 0;
  let dataDirCheckReqId = 0;
  let snapshotReqId = 0;

  onDestroy(() => {
    destroyed = true;
    syncRootCheckReqId += 1;
    dataDirCheckReqId += 1;
    snapshotReqId += 1;
  });

  const stepIndex = $derived(step === 'storage' ? 0 : step === 'telegram' ? 1 : 2);

  function normalizeWinPath(p: string): string {
    return p
      .trim()
      .replace(/^\\\\\?\\/, '')
      .replace(/[\\/]+/g, '\\')
      .replace(/\\+$/, '')
      .toLowerCase();
  }

  const pathsOverlap = $derived.by(() => {
    const a = normalizeWinPath(syncRoot);
    const b = normalizeWinPath(dataDir);
    if (!a || !b) return false;
    return a === b || a.startsWith(`${b}\\`) || b.startsWith(`${a}\\`);
  });

  function sanitizeCacheGib(raw: number): number {
    return Number.isFinite(raw) && raw > 0 ? Math.min(2048, Math.round(raw)) : 10;
  }

  async function validateSyncRoot(path: string) {
    const reqId = ++syncRootCheckReqId;
    const trimmed = path.trim();
    if (!trimmed) {
      syncRootCheck = null;
      return;
    }
    const res = await validateStoragePath(trimmed).catch(() => null);
    if (destroyed || reqId !== syncRootCheckReqId || syncRoot.trim() !== trimmed) return;
    syncRootCheck = res;
  }

  async function validateDataDir(path: string) {
    const reqId = ++dataDirCheckReqId;
    const trimmed = path.trim();
    if (!trimmed) {
      dataDirCheck = null;
      return;
    }
    const res = await validateStoragePath(trimmed).catch(() => null);
    if (destroyed || reqId !== dataDirCheckReqId || dataDir.trim() !== trimmed) return;
    dataDirCheck = res;
  }

  onMount(async () => {
    step =
      initialState.step === 'telegram'
        ? 'telegram'
        : initialState.step === 'vault'
          ? 'vault'
          : 'storage';
    telegramConnected = initialState.hasPrimaryAccount && initialState.hasChannel;
    syncRoot = initialState.syncRoot ?? '';
    dataDir = initialState.dataDir ?? '';
    cacheLimitGib = sanitizeCacheGib(initialState.cacheLimitBytes / GIB);

    try {
      const [driveList, suggested] = await Promise.all([
        listDrives(),
        suggestStoragePaths().catch(() => null),
      ]);
      if (destroyed) return;
      drives = driveList;
      if (!syncRoot && suggested) syncRoot = suggested.syncRoot;
      if (!dataDir && suggested) dataDir = suggested.dataDir;
      await Promise.all([
        syncRoot ? validateSyncRoot(syncRoot) : Promise.resolve(),
        dataDir ? validateDataDir(dataDir) : Promise.resolve(),
      ]);
    } catch (err) {
      if (destroyed) return;
      storageError = extractErrorMessage(err);
    }

    if (!destroyed && step === 'vault') {
      await loadSnapshots();
    }
  });

  async function selectDrive(drive: DriveInfo) {
    storageError = null;
    if (!drive.isNtfs) {
      storageError = t.onboarding.storage.ntfsWarning;
      return;
    }
    const base = drive.mountPoint.replace(/[\\/]+$/, '');
    syncRoot = `${base}\\TeleMount`;
    dataDir = `${base}\\TeleMountData`;
    await Promise.all([validateSyncRoot(syncRoot), validateDataDir(dataDir)]);
  }

  async function browseSyncRoot() {
    const picked = await pickFolder({
      title: t.onboarding.storage.syncRootLabel,
      defaultPath: syncRoot || undefined,
    });
    if (!picked || destroyed) return;
    storageError = null;
    syncRoot = picked;
    await validateSyncRoot(picked);
  }

  async function browseDataDir() {
    const picked = await pickFolder({
      title: t.onboarding.storage.dataDirLabel,
      defaultPath: dataDir || undefined,
    });
    if (!picked || destroyed) return;
    storageError = null;
    dataDir = picked;
    await validateDataDir(picked);
  }

  async function submitStorageStep() {
    if (storageBusy) return;
    storageError = null;
    const rootTrimmed = syncRoot.trim();
    const dataTrimmed = dataDir.trim();
    if (!rootTrimmed || !dataTrimmed) {
      storageError = t.onboarding.storage.pickNtfsFirst;
      return;
    }
    if (pathsOverlap) {
      storageError = t.onboarding.storage.invalidOverlap;
      return;
    }
    storageBusy = true;
    try {
      const rootReqId = ++syncRootCheckReqId;
      const checkRoot = await validateStoragePath(rootTrimmed);
      if (destroyed) return;
      if (rootReqId === syncRootCheckReqId) syncRootCheck = checkRoot;
      if (!checkRoot.isNtfs) {
        storageError = checkRoot.message ?? t.onboarding.storage.ntfsWarning;
        return;
      }
      const dataReqId = ++dataDirCheckReqId;
      const checkData = await validateStoragePath(dataTrimmed).catch(() => null);
      if (destroyed) return;
      if (dataReqId === dataDirCheckReqId) dataDirCheck = checkData;
      // Only `syncRoot` requires NTFS for Windows CfApi; `dataDir` may reside on any writable volume.
      const safeGib = sanitizeCacheGib(cacheLimitGib);
      cacheLimitGib = safeGib;
      await saveStorageConfig({
        syncRoot: rootTrimmed,
        dataDir: dataTrimmed,
        cacheLimitBytes: safeGib * GIB,
      });
      if (destroyed) return;
      step = 'telegram';
    } catch (err) {
      if (destroyed) return;
      storageError = extractErrorMessage(err);
    } finally {
      if (!destroyed) storageBusy = false;
    }
  }

  async function loadSnapshots() {
    const reqId = ++snapshotReqId;
    snapshotsLoading = true;
    snapshotsError = null;
    try {
      const list = await listChannelSnapshots(null);
      if (destroyed || reqId !== snapshotReqId) return;
      snapshots = list;
      if (list.length > 0) {
        if (selectedSnapshotMsgId === null) selectedSnapshotMsgId = list[0].tgMsgId;
        if (!vaultTabTouched) vaultTab = 'restore';
      } else {
        if (!vaultTabTouched) vaultTab = 'create';
        if (!passphrase && !passphraseTouched) {
          await handleGenerateKey(true, reqId);
        }
      }
    } catch (err) {
      if (destroyed || reqId !== snapshotReqId) return;
      snapshots = [];
      snapshotsError = extractErrorMessage(err);
      if (!passphrase && !passphraseTouched) {
        await handleGenerateKey(true, reqId);
      }
    } finally {
      if (!destroyed && reqId === snapshotReqId) {
        snapshotsLoading = false;
      }
    }
  }

  async function handleTelegramDone() {
    telegramConnected = true;
    vaultTabTouched = false;
    selectedSnapshotMsgId = null;
    step = 'vault';
    await loadSnapshots();
  }

  async function handleGenerateKey(auto = false, expectedReqId?: number) {
    if (!auto) vaultError = null;
    if (!auto) savedKeyConfirmed = false;
    try {
      const generated = await generateVaultPassphrase();
      if (destroyed) return;
      if (auto && (passphrase || passphraseTouched || (expectedReqId !== undefined && expectedReqId !== snapshotReqId))) {
        return;
      }
      passphrase = generated;
      if (!auto) passphraseTouched = false;
      showPassphrase = true;
    } catch (err) {
      if (destroyed || auto) return;
      vaultError = extractErrorMessage(err);
    }
  }

  async function handleCopyKey() {
    if (!passphrase) return;
    try {
      await navigator.clipboard.writeText(passphrase);
      copied = true;
      window.setTimeout(() => (copied = false), 2000);
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    }
  }

  async function handleDownloadKey() {
    if (!passphrase) return;
    const text = [
      'TeleMount Encryption Recovery Key',
      '====================================',
      `Created: ${new Date().toISOString()}`,
      '',
      passphrase,
      '',
      'Store this file safely. Without this key, encrypted files on Telegram cannot be recovered.',
    ].join('\n');

    if (isTauriRuntime()) {
      try {
        const dest = await pickSavePath({
          title: t.common.download,
          defaultPath: 'telemount-recovery-key.txt',
        });
        if (!dest) return;
        await saveRecoveryKeyFile(dest, text);
        pushToast(fmt(t.onboarding.vault.recoveryKeySaved, { path: dest }), 'success');
      } catch (err) {
        pushToast(extractErrorMessage(err), 'error');
      }
      return;
    }

    const blob = new Blob([text], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = 'telemount-recovery-key.txt';
    document.body.appendChild(a);
    a.click();
    a.remove();
    window.setTimeout(() => URL.revokeObjectURL(url), 10_000);
    pushToast(t.onboarding.vault.recoveryKeyFallback, 'info');
  }

  async function submitCreateVault() {
    if (vaultBusy) return;
    vaultError = null;
    if (passphrase.trim().length < 8) {
      vaultError = t.onboarding.vault.passphraseTooShort;
      return;
    }
    if (!savedKeyConfirmed) {
      vaultError = t.onboarding.vault.needConfirmSaved;
      return;
    }
    vaultBusy = true;
    try {
      const done = await initNewVault(passphrase.trim());
      if (destroyed) return;
      onComplete(done);
    } catch (err) {
      if (destroyed) return;
      vaultError = extractErrorMessage(err);
    } finally {
      if (!destroyed) vaultBusy = false;
    }
  }

  async function submitRestoreVault() {
    if (vaultBusy) return;
    vaultError = null;
    if (selectedSnapshotMsgId === null) {
      vaultError = t.onboarding.vault.needSnapshot;
      return;
    }
    if (restorePassphrase.trim().length < 8) {
      vaultError = t.onboarding.vault.passphraseTooShort;
      return;
    }
    vaultBusy = true;
    try {
      const done = await restoreVaultFromSnapshot({
        tgMsgId: selectedSnapshotMsgId,
        passphrase: restorePassphrase.trim(),
      });
      if (destroyed) return;
      onComplete(done);
    } catch (err) {
      if (destroyed) return;
      vaultError = extractErrorMessage(err);
    } finally {
      if (!destroyed) vaultBusy = false;
    }
  }
</script>

<div class="min-h-screen flex flex-col items-center justify-center p-5 sm:p-8">
  <div class="w-full max-w-3xl space-y-5 tm-fade-in">
    <!-- Compact header -->
    <div class="flex items-center justify-between gap-4">
      <div class="flex items-center gap-3">
        <BrandLogo size={38} />
        <div>
          <h1 class="text-lg font-semibold tracking-tight leading-tight">{t.appName}</h1>
          <p class="text-xs" style="color: var(--tm-text-muted);">{t.onboarding.subtitle}</p>
        </div>
      </div>

      <div class="flex items-center gap-1.5">
        <button
          type="button"
          class="tm-btn tm-btn-secondary !px-2.5 !py-1.5 text-xs"
          onclick={() => onThemeChange(nextTheme(theme))}
          aria-label={t.sidebar.themeLabel}
        >
          <Icon
            name={theme === 'dark' ? 'moon' : theme === 'light' ? 'sun' : 'monitor'}
            size={14}
          />
        </button>
        <button
          type="button"
          class="tm-btn tm-btn-secondary !px-2.5 !py-1.5 text-xs font-semibold"
          onclick={() => onLangChange(lang === 'en' ? 'vi' : 'en')}
        >
          {lang === 'en' ? 'VI' : 'EN'}
        </button>
      </div>
    </div>

    <!-- Stepper -->
    <div class="grid grid-cols-3 gap-2">
      {#each [
        { id: 'storage', label: t.onboarding.steps.storage, icon: 'hardDrive' as const },
        { id: 'telegram', label: t.onboarding.steps.telegram, icon: 'cloud' as const },
        { id: 'vault', label: t.onboarding.steps.vault, icon: 'lock' as const },
      ] as s, idx (s.id)}
        <div
          class="rounded-xl border px-3.5 py-2.5 flex items-center gap-2.5 transition-colors {idx === stepIndex
            ? 'tm-nav-active'
            : idx < stepIndex
              ? 'tm-surface text-emerald-700 dark:text-emerald-300'
              : 'tm-subtle opacity-70'}"
        >
          <div
            class="w-6 h-6 rounded-full flex items-center justify-center text-xs font-semibold shrink-0 {idx < stepIndex
              ? 'bg-emerald-500/15 text-emerald-600 dark:text-emerald-300'
              : idx === stepIndex
                ? 'bg-sky-500/15 text-sky-700 dark:text-sky-300'
                : 'bg-slate-200/70 dark:bg-slate-800'}"
          >
            {#if idx < stepIndex}
              <Icon name="check" size={13} />
            {:else}
              <Icon name={s.icon} size={13} />
            {/if}
          </div>
          <span class="text-[13px] font-medium truncate">{s.label}</span>
        </div>
      {/each}
    </div>

    <!-- Step Content Card -->
    <div class="tm-surface rounded-2xl p-6 space-y-5">
      {#if step === 'storage'}
        <div>
          <h2 class="text-base font-semibold">{t.onboarding.storage.title}</h2>
          <p class="text-[13px] mt-0.5" style="color: var(--tm-text-secondary);">
            {t.onboarding.storage.desc}
          </p>
        </div>

        <div class="space-y-2">
          <div class="text-xs font-medium" style="color: var(--tm-text-secondary);">
            {t.onboarding.storage.selectDrive}
          </div>
          <div class="grid grid-cols-1 gap-2.5 sm:grid-cols-3">
            {#each drives as drive (drive.mountPoint)}
              <button
                type="button"
                onclick={() => selectDrive(drive)}
                class="text-left rounded-xl border p-3 transition-colors cursor-pointer {syncRoot
                  .toUpperCase()
                  .startsWith(drive.mountPoint.slice(0, 2).toUpperCase()) && drive.isNtfs
                  ? 'border-sky-500 bg-sky-500/8 dark:bg-sky-500/12'
                  : drive.isNtfs
                    ? 'hover:bg-slate-500/5'
                    : 'border-amber-400/60 bg-amber-50/60 dark:bg-amber-950/25 opacity-90'}"
              >
                <div class="flex items-center justify-between gap-2">
                  <span class="text-sm font-semibold tabular-nums">
                    {drive.mountPoint.replace(/\\$/, '')} {drive.label}
                  </span>
                  <span
                    class="rounded px-1.5 py-0.5 text-[11px] font-medium {drive.isNtfs
                      ? 'bg-emerald-500/12 text-emerald-700 dark:text-emerald-300'
                      : 'bg-amber-500/20 text-amber-800 dark:text-amber-300'}"
                  >
                    {drive.fileSystem}
                  </span>
                </div>
                <div class="mt-1.5 text-xs tabular-nums" style="color: var(--tm-text-muted);">
                  {fmt(t.common.freeOf, {
                    free: formatBytes(drive.freeBytes),
                    total: formatBytes(drive.totalBytes),
                  })}
                </div>
                <div class="mt-2 flex items-center gap-1.5 flex-wrap">
                  {#if drive.recommended}
                    <span class="rounded px-1.5 py-0.5 text-[11px] font-medium bg-sky-500/15 text-sky-700 dark:text-sky-300">
                      {t.common.recommended}
                    </span>
                  {/if}
                  {#if drive.isSystemDrive}
                    <span
                      class="rounded px-1.5 py-0.5 text-[11px]"
                      style="background-color: var(--tm-bg-subtle); color: var(--tm-text-muted);"
                    >
                      {t.common.systemDrive}
                    </span>
                  {/if}
                  {#if !drive.isNtfs}
                    <span class="rounded px-1.5 py-0.5 text-[11px] font-medium bg-amber-500/15 text-amber-800 dark:text-amber-300">
                      {t.common.nonNtfs}
                    </span>
                  {/if}
                </div>
              </button>
            {/each}
          </div>
          {#if drives.some((d) => !d.isNtfs) || (syncRootCheck && !syncRootCheck.isNtfs)}
            <p class="text-xs flex items-start gap-1.5 text-amber-700 dark:text-amber-300">
              <Icon name="warning" size={14} class="mt-0.5" />
              <span>{t.onboarding.storage.ntfsWarning}</span>
            </p>
          {/if}
        </div>

        <div class="grid grid-cols-1 gap-4 sm:grid-cols-2">
          <div class="space-y-1">
            <label for="wiz-sync-root" class="text-xs font-medium" style="color: var(--tm-text-secondary);">
              {t.onboarding.storage.syncRootLabel}
            </label>
            <div class="flex gap-2">
              <input
                id="wiz-sync-root"
                class="tm-input text-[13px]"
                bind:value={syncRoot}
                oninput={() => {
                  syncRootCheckReqId += 1;
                  syncRootCheck = null;
                  storageError = null;
                }}
                onblur={() => void validateSyncRoot(syncRoot)}
              />
              <button type="button" class="tm-btn tm-btn-secondary" onclick={browseSyncRoot}>
                {t.common.browse}
              </button>
            </div>
            <div class="flex items-center justify-between gap-2 text-xs" style="color: var(--tm-text-muted);">
              <span>{t.onboarding.storage.syncRootHint}</span>
              {#if syncRootCheck && syncRootCheck.fileSystem}
                <span class={syncRootCheck.isNtfs ? 'text-emerald-600 dark:text-emerald-400 font-medium' : 'text-amber-600 dark:text-amber-400 font-medium'}>
                  {syncRootCheck.fileSystem}
                </span>
              {/if}
            </div>
          </div>

          <div class="space-y-1">
            <label for="wiz-data-dir" class="text-xs font-medium" style="color: var(--tm-text-secondary);">
              {t.onboarding.storage.dataDirLabel}
            </label>
            <div class="flex gap-2">
              <input
                id="wiz-data-dir"
                class="tm-input text-[13px]"
                bind:value={dataDir}
                oninput={() => {
                  dataDirCheckReqId += 1;
                  dataDirCheck = null;
                  storageError = null;
                }}
                onblur={() => void validateDataDir(dataDir)}
              />
              <button type="button" class="tm-btn tm-btn-secondary" onclick={browseDataDir}>
                {t.common.browse}
              </button>
            </div>
            <div class="flex items-center justify-between gap-2 text-xs" style="color: var(--tm-text-muted);">
              <span>{t.onboarding.storage.dataDirHint}</span>
              {#if dataDirCheck && dataDirCheck.fileSystem}
                <span class={dataDirCheck.isNtfs ? 'text-emerald-600 dark:text-emerald-400 font-medium' : 'text-amber-600 dark:text-amber-400 font-medium'}>
                  {dataDirCheck.fileSystem}
                </span>
              {/if}
            </div>
          </div>
        </div>

        <div class="space-y-1.5">
          <div class="flex items-center justify-between gap-2">
            <label for="wiz-cache-limit" class="text-xs font-medium" style="color: var(--tm-text-secondary);">
              {t.onboarding.storage.cacheLimitLabel}
            </label>
            <div class="flex items-center gap-1.5">
              {#each [5, 10, 25, 50] as preset (preset)}
                <button
                  type="button"
                  class="rounded-md border px-2 py-0.5 text-xs tabular-nums cursor-pointer {cacheLimitGib === preset
                    ? 'border-sky-500 bg-sky-500/12 text-sky-700 dark:text-sky-300 font-medium'
                    : 'hover:bg-slate-500/5'}"
                  onclick={() => (cacheLimitGib = preset)}
                >
                  {preset} GiB
                </button>
              {/each}
            </div>
          </div>
          <div class="flex items-center gap-2">
            <input
              id="wiz-cache-limit"
              type="number"
              min="1"
              max="2048"
              class="tm-input max-w-[120px] tabular-nums"
              bind:value={cacheLimitGib}
            />
            <span class="text-xs font-medium">GiB</span>
            <span class="text-xs ml-2" style="color: var(--tm-text-muted);">
              {t.onboarding.storage.cacheLimitHint}
            </span>
          </div>
        </div>

        {#if storageError || pathsOverlap}
          <div class="rounded-lg border border-rose-300/70 bg-rose-50 px-3 py-2 text-xs text-rose-800 dark:border-rose-800 dark:bg-rose-950/60 dark:text-rose-200 flex items-start gap-2">
            <Icon name="error" size={14} class="mt-0.5" />
            <span>{pathsOverlap ? t.onboarding.storage.invalidOverlap : storageError}</span>
          </div>
        {/if}

        <div class="flex justify-end pt-2 border-t">
          <button
            type="button"
            class="tm-btn tm-btn-primary !px-5"
            disabled={storageBusy || pathsOverlap}
            onclick={submitStorageStep}
          >
            <span>{t.common.next}</span>
            <Icon name="chevronRight" size={14} />
          </button>
        </div>
      {:else if step === 'telegram'}
        <div>
          <h2 class="text-base font-semibold">{t.onboarding.telegram.title}</h2>
          <p class="text-[13px] mt-0.5" style="color: var(--tm-text-secondary);">
            {t.onboarding.telegram.desc}
          </p>
        </div>

        {#if telegramConnected}
          <div class="rounded-xl border border-amber-400/50 bg-amber-50/70 dark:bg-amber-950/30 px-3.5 py-2.5 flex items-start gap-2 text-xs text-amber-900 dark:text-amber-200">
            <Icon name="info" size={14} class="mt-0.5 shrink-0 text-amber-600 dark:text-amber-400" />
            <span>{t.onboarding.telegram.alreadyConnectedNote}</span>
          </div>
        {/if}

        <TelegramAuthFlow {lang} role="primary" onComplete={handleTelegramDone} />

        <div class="flex items-center justify-between pt-2 border-t">
          <button type="button" class="tm-btn tm-btn-ghost" onclick={() => (step = 'storage')}>
            {t.common.back}
          </button>
          {#if telegramConnected}
            <button
              type="button"
              class="tm-btn tm-btn-primary !px-5"
              onclick={() => void handleTelegramDone()}
            >
              <span>{t.common.next}</span>
              <Icon name="chevronRight" size={14} />
            </button>
          {/if}
        </div>
      {:else}
        <div>
          <h2 class="text-base font-semibold">{t.onboarding.vault.title}</h2>
          <p class="text-[13px] mt-0.5" style="color: var(--tm-text-secondary);">
            {t.onboarding.vault.desc}
          </p>
        </div>

        {#if snapshotsLoading}
          <div class="rounded-xl border px-3.5 py-2.5 flex items-center gap-2 text-xs tm-subtle" style="color: var(--tm-text-muted);">
            <Icon name="refresh" size={13} class="animate-spin" />
            <span>{t.onboarding.vault.loadingSnapshots}</span>
          </div>
        {:else if snapshotsError}
          <div class="rounded-xl border border-amber-400/50 bg-amber-50/70 dark:bg-amber-950/30 px-3.5 py-2.5 flex items-start justify-between gap-3 text-xs text-amber-900 dark:text-amber-200">
            <div class="flex items-start gap-2 min-w-0">
              <Icon name="warning" size={15} class="mt-0.5 shrink-0 text-amber-600 dark:text-amber-400" />
              <div class="min-w-0">
                <div class="font-semibold">{t.onboarding.vault.snapshotsErrorTitle}</div>
                <div class="break-words opacity-90">{snapshotsError}</div>
              </div>
            </div>
            <button
              type="button"
              class="tm-btn tm-btn-secondary !py-1 !px-2.5 text-xs shrink-0"
              onclick={() => void loadSnapshots()}
            >
              <Icon name="refresh" size={12} />
              <span>{t.common.retry}</span>
            </button>
          </div>
        {:else if snapshots.length > 0}
          <div class="rounded-xl border border-sky-500/35 bg-sky-500/8 px-3.5 py-2.5 flex items-start gap-2.5 text-xs">
            <Icon name="info" size={15} class="mt-0.5 text-sky-600 dark:text-sky-400" />
            <div>
              <div class="font-semibold text-sky-900 dark:text-sky-200">
                {t.onboarding.vault.detectedTitle}
              </div>
              <div style="color: var(--tm-text-secondary);">
                {fmt(t.onboarding.vault.detectedDesc, { file: snapshots[0].fileName })}
              </div>
            </div>
          </div>
        {/if}

        <div
          class="inline-flex rounded-lg p-0.5 border"
          style="background-color: var(--tm-bg-subtle);"
          role="tablist"
        >
          <button
            type="button"
            role="tab"
            aria-selected={vaultTab === 'create'}
            class="px-3.5 py-1.5 text-xs font-medium rounded-md cursor-pointer {vaultTab === 'create'
              ? 'bg-white text-slate-900 shadow-xs dark:bg-slate-800 dark:text-slate-100'
              : 'text-slate-600 dark:text-slate-400'}"
            onclick={() => {
              vaultTabTouched = true;
              vaultTab = 'create';
              vaultError = null;
              if (!passphrase && !passphraseTouched) void handleGenerateKey();
            }}
          >
            {t.onboarding.vault.createTab}
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={vaultTab === 'restore'}
            class="px-3.5 py-1.5 text-xs font-medium rounded-md cursor-pointer {vaultTab === 'restore'
              ? 'bg-white text-slate-900 shadow-xs dark:bg-slate-800 dark:text-slate-100'
              : 'text-slate-600 dark:text-slate-400'}"
            onclick={() => {
              vaultTabTouched = true;
              vaultTab = 'restore';
              vaultError = null;
            }}
          >
            {t.onboarding.vault.restoreTab}
            {#if snapshots.length > 0}
              <span class="ml-1 tabular-nums opacity-75">({snapshots.length})</span>
            {/if}
          </button>
        </div>

        {#if vaultTab === 'create'}
          <div class="space-y-3">
            <div class="space-y-1">
              <div class="flex items-center justify-between">
                <label for="wiz-pass" class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                  {t.onboarding.vault.passphraseLabel}
                </label>
                <div class="flex items-center gap-1.5">
                  <button type="button" class="tm-btn tm-btn-ghost !py-1 !px-2 text-xs" onclick={() => (showPassphrase = !showPassphrase)}>
                    {showPassphrase ? t.onboarding.vault.hide : t.onboarding.vault.show}
                  </button>
                  <button type="button" class="tm-btn tm-btn-ghost !py-1 !px-2 text-xs" onclick={() => void handleGenerateKey(false)}>
                    <Icon name="sparkles" size={13} />
                    <span>{t.onboarding.vault.generate}</span>
                  </button>
                </div>
              </div>
              <input
                id="wiz-pass"
                class="tm-input font-mono text-[13px]"
                type={showPassphrase ? 'text' : 'password'}
                placeholder={t.onboarding.vault.passphrasePlaceholder}
                bind:value={passphrase}
                oninput={() => (passphraseTouched = true)}
              />
            </div>

            <div class="flex items-center gap-2 flex-wrap">
              <button type="button" class="tm-btn tm-btn-secondary" disabled={!passphrase} onclick={handleCopyKey}>
                <Icon name={copied ? 'check' : 'copy'} size={14} />
                <span>{copied ? t.common.copied : t.common.copy}</span>
              </button>
              <button type="button" class="tm-btn tm-btn-secondary" disabled={!passphrase} onclick={handleDownloadKey}>
                <Icon name="download" size={14} />
                <span>{t.common.download}</span>
              </button>
            </div>

            <label class="flex items-start gap-2.5 rounded-xl border p-3 cursor-pointer tm-subtle">
              <input
                type="checkbox"
                class="mt-0.5 accent-sky-600 w-4 h-4 rounded"
                bind:checked={savedKeyConfirmed}
              />
              <span class="text-xs leading-relaxed" style="color: var(--tm-text-secondary);">
                {t.onboarding.vault.savedCheckbox}
              </span>
            </label>
          </div>
        {:else}
          <div class="space-y-3">
            {#if snapshotsLoading}
              <div class="tm-subtle rounded-xl p-4 text-xs text-center" style="color: var(--tm-text-muted);">
                {t.onboarding.vault.loadingSnapshots}
              </div>
            {:else if snapshots.length === 0}
              <div class="tm-subtle rounded-xl p-4 text-xs text-center" style="color: var(--tm-text-muted);">
                {t.onboarding.vault.noSnapshots}
              </div>
            {:else}
              <div class="space-y-1.5">
                <div class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                  {t.onboarding.vault.snapshotLabel}
                </div>
                <div class="rounded-xl border divide-y overflow-hidden">
                  {#each snapshots as snap (snap.tgMsgId)}
                    <label class="flex items-center justify-between gap-3 px-3.5 py-2.5 cursor-pointer hover:bg-slate-500/5">
                      <div class="flex items-center gap-2.5 min-w-0">
                        <input
                          type="radio"
                          name="snap-choice"
                          value={snap.tgMsgId}
                          bind:group={selectedSnapshotMsgId}
                          class="accent-sky-600"
                        />
                        <div class="min-w-0">
                          <div class="text-[13px] font-medium truncate">{snap.fileName}</div>
                          <div class="text-xs tabular-nums" style="color: var(--tm-text-muted);">
                            Watermark #{snap.watermarkMsgId} • {formatBytes(snap.cipherSize)}
                          </div>
                        </div>
                      </div>
                      <span class="text-xs tabular-nums shrink-0" style="color: var(--tm-text-muted);">
                        {formatTimestamp(snap.createdAt, lang)}
                      </span>
                    </label>
                  {/each}
                </div>
              </div>
              <label class="block space-y-1">
                <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
                  {t.onboarding.vault.passphraseLabel}
                </span>
                <input
                  class="tm-input"
                  type="password"
                  placeholder={t.onboarding.vault.restorePassphrasePlaceholder}
                  bind:value={restorePassphrase}
                />
              </label>
            {/if}
          </div>
        {/if}

        {#if vaultError}
          <div class="rounded-lg border border-rose-300/70 bg-rose-50 px-3 py-2 text-xs text-rose-800 dark:border-rose-800 dark:bg-rose-950/60 dark:text-rose-200 flex items-start gap-2">
            <Icon name="error" size={14} class="mt-0.5" />
            <span>{vaultError}</span>
          </div>
        {/if}

        <div class="flex items-center justify-between pt-2 border-t">
          <button
            type="button"
            class="tm-btn tm-btn-ghost"
            onclick={() => {
              snapshotReqId += 1;
              snapshotsLoading = false;
              snapshotsError = null;
              step = 'telegram';
            }}
          >
            {t.common.back}
          </button>
          {#if vaultTab === 'create'}
            <button
              type="button"
              class="tm-btn tm-btn-primary !px-5"
              disabled={vaultBusy}
              onclick={submitCreateVault}
            >
              <Icon name="lock" size={14} />
              <span>{t.onboarding.vault.createBtn}</span>
            </button>
          {:else}
            <button
              type="button"
              class="tm-btn tm-btn-primary !px-5"
              disabled={vaultBusy || snapshots.length === 0}
              onclick={submitRestoreVault}
            >
              <Icon name="restore" size={14} />
              <span>{t.onboarding.vault.restoreBtn}</span>
            </button>
          {/if}
        </div>
      {/if}
    </div>
  </div>
</div>
