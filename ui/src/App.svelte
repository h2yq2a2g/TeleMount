<script lang="ts">
  import { onDestroy, onMount } from 'svelte';
  import type { UnlistenFn } from '@tauri-apps/api/event';
  import BrandLogo from './components/BrandLogo.svelte';
  import Icon, { type IconName } from './components/Icon.svelte';
  import OnboardingWizard from './components/OnboardingWizard.svelte';
  import ToastHost from './components/ToastHost.svelte';
  import AccountsBackupTab from './components/tabs/AccountsBackupTab.svelte';
  import LocalSyncTab from './components/tabs/LocalSyncTab.svelte';
  import OverviewTab from './components/tabs/OverviewTab.svelte';
  import SettingsTab from './components/tabs/SettingsTab.svelte';
  import VersionsTrashTab from './components/tabs/VersionsTrashTab.svelte';
  import { extractErrorMessage, fmt, getDictionary } from './lib/i18n';
  import {
    getAppVersion,
    getDashboardOverview,
    getLatestUpdate,
    getOnboardingState,
    installUpdate,
    listConflicts,
    onConflictEvent,
    onDashboardEvent,
    onTransfersEvent,
    onUpdateEvent,
    setLanguage,
  } from './lib/ipc';
  import { applyTheme, loadSavedTheme, nextTheme, pushToast } from './lib/ui.svelte';
  import type {
    DashboardOverview,
    Language,
    OnboardingState,
    SyncConflict,
    TabId,
    ThemeMode,
    TransferItem,
    UpdateInfo,
  } from './lib/types';

  let lang = $state<Language>('en');
  let theme = $state<ThemeMode>(loadSavedTheme());
  let activeTab = $state<TabId>('overview');
  let version = $state('1.0.0');
  let bootstrapping = $state(true);

  let onboarding = $state<OnboardingState | null>(null);
  let dashboard = $state<DashboardOverview | null>(null);
  let dashboardError = $state<string | null>(null);
  let startingRuntime = $state(false);
  let transfers = $state<TransferItem[]>([]);
  let hasLiveTransfers = $state(false);
  let conflicts = $state<SyncConflict[]>([]);
  let updateInfo = $state<UpdateInfo | null>(null);
  let updateDismissed = $state(false);
  let installingBannerUpdate = $state(false);
  let trashCountOverride = $state<number | null>(null);
  let settingsDirty = $state(false);
  let receivedUpdateEvent = false;

  const t = $derived(getDictionary(lang));
  const needsOnboarding = $derived(onboarding !== null && onboarding.step !== 'complete');
  const effectiveTrashCount = $derived(trashCountOverride ?? dashboard?.trashCount ?? 0);
  const unresolvedConflictCount = $derived(
    conflicts.filter((c) => c.resolution === 'unresolved').length,
  );
  const isOnline = $derived((dashboard?.connectedAccounts ?? 0) > 0 && (dashboard?.syncStatus.connected ?? false));
  const hasFloodWait = $derived((dashboard?.floodWait?.secondsRemaining ?? 0) > 0);

  const navItems: { id: TabId; icon: IconName; label: () => string }[] = [
    { id: 'overview', icon: 'home', label: () => t.nav.overview },
    { id: 'versionsTrash', icon: 'history', label: () => t.nav.versionsTrash },
    { id: 'localSync', icon: 'folderSync', label: () => t.nav.localSync },
    { id: 'accountsBackup', icon: 'shield', label: () => t.nav.accountsBackup },
    { id: 'settings', icon: 'settings', label: () => t.nav.settings },
  ];

  let unlisteners: UnlistenFn[] = [];
  let mediaQuery: MediaQueryList | null = null;
  let disposed = false;

  $effect(() => {
    if (typeof document !== 'undefined') {
      document.documentElement.lang = lang;
    }
  });

  function onSystemSchemeChange() {
    if (theme === 'auto') applyTheme('auto');
  }

  function setTheme(mode: ThemeMode) {
    theme = mode;
    applyTheme(mode);
  }

  function handleLangChange(next: Language, persist = true) {
    lang = next;
    if (!persist) return;
    void setLanguage(next).catch((err) => {
      if (onboarding?.step === 'complete') {
        pushToast(extractErrorMessage(err), 'error');
      }
    });
  }

  function isActivatingError(err: unknown): boolean {
    if (err && typeof err === 'object' && 'code' in err && typeof err.code === 'string') {
      const code = err.code.toLowerCase();
      if (code === 'auth_required' || code === 'authrequired') return true;
    }
    const msg = extractErrorMessage(err).toLowerCase();
    return msg.includes('not initialized') || msg.includes('activating');
  }

  function fetchConflictsIfNeeded(transitionedFromNull: boolean, ov: DashboardOverview) {
    if (transitionedFromNull || (ov.syncStatus.unresolvedConflicts > 0 && conflicts.length === 0)) {
      void listConflicts()
        .then((cf) => {
          if (!disposed) conflicts = cf;
        })
        .catch(() => {});
    }
  }

  async function refreshDashboard(options?: { retryColdStart?: boolean }) {
    const maxAttempts = options?.retryColdStart ? 30 : 1;
    dashboardError = null;
    if (options?.retryColdStart && !dashboard) {
      startingRuntime = true;
    }
    try {
      for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
        if (disposed) return;
        try {
          const [ov, cf] = await Promise.all([
            getDashboardOverview(),
            listConflicts().catch(() => [] as SyncConflict[]),
          ]);
          if (disposed) return;
          dashboard = ov;
          dashboardError = null;
          startingRuntime = false;
          if (!hasLiveTransfers) {
            transfers = ov.activeTransfers;
          }
          conflicts = cf;
          trashCountOverride = null;
          return;
        } catch (err) {
          if (disposed) return;
          if (options?.retryColdStart && isActivatingError(err) && attempt < maxAttempts) {
            if (dashboard) {
              startingRuntime = false;
              fetchConflictsIfNeeded(true, dashboard);
              return;
            }
            await new Promise((r) => window.setTimeout(r, 400));
            if (disposed) return;
            if (dashboard) {
              startingRuntime = false;
              fetchConflictsIfNeeded(true, dashboard);
              return;
            }
            continue;
          }
          startingRuntime = false;
          const message = extractErrorMessage(err);
          dashboardError = message;
          if (!options?.retryColdStart || !isActivatingError(err)) {
            pushToast(message, 'error');
          }
          return;
        }
      }
    } finally {
      if (!disposed && (dashboard !== null || dashboardError !== null)) {
        startingRuntime = false;
      }
    }
  }

  async function attachEventListeners() {
    const subs = await Promise.all([
      onTransfersEvent((items) => {
        if (disposed) return;
        hasLiveTransfers = true;
        transfers = items;
      }),
      onDashboardEvent((ov) => {
        if (disposed) return;
        const wasNull = dashboard === null;
        dashboard = ov;
        dashboardError = null;
        startingRuntime = false;
        trashCountOverride = null;
        fetchConflictsIfNeeded(wasNull, ov);
      }),
      onConflictEvent((conflict) => {
        if (disposed) return;
        if (!conflicts.some((c) => c.conflictId === conflict.conflictId)) {
          conflicts = [conflict, ...conflicts];
          pushToast(
            `${conflict.fileName} — ${fmt(t.overview.remoteDevice, { device: conflict.remoteDeviceName })}`,
            'warning',
          );
        }
      }),
      onUpdateEvent((info) => {
        if (disposed) return;
        receivedUpdateEvent = true;
        updateInfo = info;
        if (info.updateAvailable) updateDismissed = false;
      }),
    ]);
    if (disposed) {
      for (const unlisten of subs) {
        unlisten();
      }
      return;
    }
    unlisteners.push(...subs);
  }

  onMount(async () => {
    applyTheme(theme);
    mediaQuery = window.matchMedia('(prefers-color-scheme: dark)');
    mediaQuery.addEventListener('change', onSystemSchemeChange);

    try {
      const [ver, ob, latest] = await Promise.all([
        getAppVersion(),
        getOnboardingState(),
        getLatestUpdate().catch(() => null),
      ]);
      if (disposed) return;
      version = ver;
      onboarding = ob;
      lang = ob.language;
      if (latest && !receivedUpdateEvent) {
        updateInfo = latest;
      }
      await attachEventListeners();
      if (disposed) return;
      if (ob.step === 'complete') {
        bootstrapping = false;
        void refreshDashboard({ retryColdStart: true });
      }
    } catch (err) {
      if (disposed) return;
      dashboardError = extractErrorMessage(err);
      pushToast(dashboardError, 'error');
    } finally {
      if (!disposed) bootstrapping = false;
    }
  });

  onDestroy(() => {
    disposed = true;
    for (const unlisten of unlisteners) {
      unlisten();
    }
    unlisteners = [];
    mediaQuery?.removeEventListener('change', onSystemSchemeChange);
  });

  async function handleOnboardingComplete(next: OnboardingState) {
    onboarding = next;
    activeTab = 'overview';
    hasLiveTransfers = false;
    await Promise.all([
      setLanguage(lang).catch(() => {}),
      refreshDashboard({ retryColdStart: true }),
    ]);
  }

  async function handleInstallBannerUpdate() {
    installingBannerUpdate = true;
    try {
      await installUpdate();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      installingBannerUpdate = false;
    }
  }
</script>

{#if bootstrapping}
  <div class="min-h-screen flex items-center justify-center">
    <BrandLogo size={42} />
  </div>
{:else if needsOnboarding && onboarding}
  <OnboardingWizard
    initialState={onboarding}
    {lang}
    {theme}
    onLangChange={(l) => handleLangChange(l)}
    onThemeChange={setTheme}
    onComplete={handleOnboardingComplete}
  />
{:else}
  <div class="min-h-screen flex">
    <!-- Compact Native-Feeling Sidebar -->
    <aside class="tm-sidebar w-60 shrink-0 flex flex-col p-3.5 sticky top-0 h-screen select-none">
      <!-- Brand -->
      <div class="flex items-center gap-2.5 px-1.5 pt-0.5 pb-3">
        <BrandLogo size={30} />
        <div class="min-w-0">
          <div class="text-[14.5px] font-semibold tracking-tight leading-tight">
            {t.appName}
          </div>
          <div class="text-[11px] truncate" style="color: var(--tm-text-muted);">
            {t.tagline}
          </div>
        </div>
      </div>

      <!-- Active channel pill -->
      <div
        class="mx-1 mb-4 rounded-xl px-2.5 py-2 border flex items-center gap-2"
        style="background-color: var(--tm-bg-elevated);"
      >
        <Icon name="cloud" size={14} class="text-sky-600 dark:text-sky-400" />
        <span class="text-xs font-medium truncate flex-1">
          {dashboard?.activeChannelTitle ?? t.sidebar.noChannel}
        </span>
      </div>

      <!-- 5 Primary Nav Items -->
      <nav class="flex flex-col gap-1 flex-1">
        {#each navItems as item (item.id)}
          <button
            type="button"
            onclick={() => (activeTab = item.id)}
            class="w-full flex items-center gap-2.5 rounded-lg border px-2.5 py-2 text-[13px] cursor-pointer transition-colors {activeTab === item.id
              ? 'tm-nav-active'
              : 'tm-nav-idle'}"
          >
            <Icon name={item.icon} size={16} />
            <span class="flex-1 text-left truncate">{item.label()}</span>
            {#if item.id === 'versionsTrash' && effectiveTrashCount > 0}
              <span
                class="rounded-full px-1.5 py-0 text-[10.5px] tabular-nums font-medium"
                style="background-color: var(--tm-bg-hover); color: var(--tm-text-secondary);"
              >
                {effectiveTrashCount}
              </span>
            {:else if item.id === 'overview' && unresolvedConflictCount > 0}
              <span
                class="rounded-full px-1.5 py-0 text-[10.5px] tabular-nums font-medium bg-amber-500/20 text-amber-800 dark:text-amber-300"
              >
                {unresolvedConflictCount}
              </span>
            {/if}
          </button>
        {/each}
      </nav>

      <!-- Footer: Status + EN/VI + Theme + Version -->
      <div class="border-t pt-3 mt-3 space-y-2.5 px-1">
        <div class="flex items-center justify-between gap-2 text-xs">
          <span class="inline-flex items-center gap-1.5 font-medium truncate">
            <span
              class="w-2 h-2 rounded-full shrink-0 {startingRuntime && !dashboard
                ? 'bg-sky-500 animate-pulse'
                : hasFloodWait
                  ? 'bg-amber-500 animate-pulse'
                  : dashboard?.syncPaused
                    ? 'bg-amber-500'
                    : isOnline
                      ? 'bg-emerald-500'
                      : 'bg-rose-500'}"
            ></span>
            <span class="truncate" style="color: var(--tm-text-secondary);">
              {startingRuntime && !dashboard
                ? t.sidebar.starting
                : hasFloodWait
                  ? t.sidebar.floodWait
                  : dashboard?.syncPaused
                    ? t.sidebar.paused
                    : isOnline
                      ? t.sidebar.online
                      : t.sidebar.offline}
            </span>
          </span>
          <span class="tabular-nums text-[11px] shrink-0" style="color: var(--tm-text-muted);">
            v{version}
          </span>
        </div>

        <div class="flex items-center gap-1.5">
          <button
            type="button"
            class="tm-btn tm-btn-secondary flex-1 !py-1 !px-2 text-xs"
            onclick={() => handleLangChange(lang === 'en' ? 'vi' : 'en')}
            title={t.sidebar.languageLabel}
          >
            {lang === 'en' ? 'EN → VI' : 'VI → EN'}
          </button>
          <button
            type="button"
            class="tm-btn tm-btn-secondary !py-1 !px-2 text-xs"
            onclick={() => setTheme(nextTheme(theme))}
            aria-label={t.sidebar.themeLabel}
            title="{t.sidebar.themeLabel}: {theme === 'auto' ? t.sidebar.themeAuto : theme === 'light' ? t.sidebar.themeLight : t.sidebar.themeDark}"
          >
            <Icon
              name={theme === 'dark' ? 'moon' : theme === 'light' ? 'sun' : 'monitor'}
              size={14}
            />
          </button>
        </div>
      </div>
    </aside>

    <!-- Main Workspace -->
    <main class="flex-1 min-w-0 overflow-y-auto">
      <div class="max-w-5xl mx-auto p-5 sm:p-6 space-y-4">
        {#if updateInfo?.updateAvailable && !updateDismissed}
          <div
            class="rounded-xl border border-sky-500/35 bg-sky-500/10 px-4 py-2.5 flex items-center justify-between gap-3 flex-wrap tm-fade-in"
          >
            <div class="flex items-center gap-2 text-[13px]">
              <Icon name="sparkles" size={15} class="text-sky-600 dark:text-sky-400" />
              <span class="font-medium">
                {fmt(t.common.updateReady, { version: updateInfo.latestVersion ?? '' })}
              </span>
            </div>
            <div class="flex items-center gap-2">
              <button
                type="button"
                class="tm-btn tm-btn-ghost !py-1 !px-2 text-xs"
                onclick={() => (updateDismissed = true)}
              >
                {t.common.dismiss}
              </button>
              <button
                type="button"
                class="tm-btn tm-btn-primary !py-1 !px-3 text-xs"
                disabled={installingBannerUpdate}
                onclick={handleInstallBannerUpdate}
              >
                {installingBannerUpdate ? t.common.installing : t.common.installNow}
              </button>
            </div>
          </div>
        {/if}

        {#if activeTab === 'overview'}
          {#if dashboard}
            <OverviewTab
              {lang}
              {dashboard}
              {transfers}
              {hasLiveTransfers}
              {conflicts}
              onRefresh={() => refreshDashboard()}
            />
          {:else if startingRuntime}
            <div class="tm-surface rounded-2xl p-10 text-center space-y-2.5">
              <Icon name="refresh" size={22} class="mx-auto animate-spin text-sky-500" />
              <div class="text-sm font-medium">{t.overview.startingTitle}</div>
              <div class="text-xs" style="color: var(--tm-text-muted);">
                {t.overview.startingDesc}
              </div>
            </div>
          {:else}
            <div class="tm-surface rounded-2xl p-8 text-center space-y-3">
              <div class="text-xs" style="color: var(--tm-text-muted);">
                {dashboardError ?? t.overview.loadFailed}
              </div>
              <button
                type="button"
                class="tm-btn tm-btn-secondary"
                onclick={() => void refreshDashboard({ retryColdStart: true })}
              >
                <Icon name="refresh" size={14} />
                <span>{t.common.retry}</span>
              </button>
            </div>
          {/if}
        {:else if activeTab === 'versionsTrash'}
          <VersionsTrashTab
            {lang}
            syncRoot={dashboard?.syncRoot ?? onboarding?.syncRoot ?? ''}
            onTrashCountChange={(c) => (trashCountOverride = c)}
          />
        {:else if activeTab === 'localSync'}
          <LocalSyncTab
            {lang}
            deviceName={dashboard?.syncStatus.deviceName ?? 'Windows-PC'}
            {unresolvedConflictCount}
            onOpenOverview={() => (activeTab = 'overview')}
          />
        {:else if activeTab === 'accountsBackup'}
          <AccountsBackupTab
            {lang}
            connectedAccounts={dashboard?.connectedAccounts ?? 0}
            primaryConnected={dashboard?.syncStatus.connected ?? false}
            onRefreshDashboard={() => refreshDashboard()}
          />
        {:else if activeTab === 'settings'}
          <SettingsTab
            {lang}
            {theme}
            {updateInfo}
            syncPaused={dashboard?.syncPaused}
            onLangChange={(l) => handleLangChange(l, false)}
            onThemeChange={setTheme}
            onUpdateInfo={(info) => {
              receivedUpdateEvent = true;
              updateInfo = info;
              if (info.updateAvailable) updateDismissed = false;
            }}
            onDirtyChange={(d) => (settingsDirty = d)}
            onSettingsSaved={() => refreshDashboard()}
          />
        {/if}
      </div>
    </main>
  </div>
{/if}

<ToastHost
  dismissLabel={t.common.dismiss}
  bottomOffset={activeTab === 'settings' && settingsDirty}
/>
