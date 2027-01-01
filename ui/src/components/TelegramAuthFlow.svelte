<script lang="ts">
  import { onDestroy } from 'svelte';
  import { extractErrorMessage, fmt, getDictionary } from '../lib/i18n';
  import {
    openExternalUrl,
    tgCancelAuth,
    tgCreatePrivateChannel,
    tgListChannels,
    tgPollQrLogin,
    tgSelectChannel,
    tgSendPhoneCode,
    tgStartQrLogin,
    tgVerify2faPassword,
    tgVerifyPhoneCode,
  } from '../lib/ipc';
  import type {
    AccountRole,
    AccountSummary,
    ChannelSummary,
    Language,
    QrLoginState,
  } from '../lib/types';
  import Icon from './Icon.svelte';

  let {
    lang,
    role,
    showLabelField = false,
    onComplete,
  }: {
    lang: Language;
    role: AccountRole;
    showLabelField?: boolean;
    onComplete: (account: AccountSummary, channel: ChannelSummary) => void;
  } = $props();

  const t = $derived(getDictionary(lang));

  let authMethod = $state<'qr' | 'phone'>('qr');
  let phase = $state<'credentials' | 'otp' | 'password' | 'channel'>('credentials');
  let apiIdInput = $state('');
  let apiHash = $state('');
  let accountLabel = $state('');
  let phone = $state('');
  let otpCode = $state('');
  let password = $state('');
  let passwordHint = $state<string | null>(null);
  let authorizedName = $state<string | null>(null);

  let sessionKey = $state<string | null>(null);
  let qrState = $state<QrLoginState | null>(null);
  let qrSecondsLeft = $state(0);
  let qrExpired = $state(false);

  let channels = $state<ChannelSummary[]>([]);
  let channelSearch = $state('');
  let newChannelTitle = $state('TeleMount Vault');
  let createdChannelId = $state<number | null>(null);
  let loading = $state(false);
  let loadingChannels = $state(false);
  let errorMsg = $state<string | null>(null);

  const filteredChannels = $derived.by(() => {
    const q = channelSearch.trim().toLowerCase();
    if (!q) return channels;
    return channels.filter(
      (ch) => ch.title.toLowerCase().includes(q) || String(ch.channelId).includes(q),
    );
  });

  let pollTimer: number | null = null;
  let tickTimer: number | null = null;
  let pollingInFlight = false;
  let attemptId = 0;
  let destroyed = false;
  let completed = false;

  const qrImgSrc = $derived.by(() => {
    if (!qrState?.svg) return null;
    if (qrState.svg.startsWith('data:image/')) return qrState.svg;
    return `data:image/svg+xml;charset=utf-8,${encodeURIComponent(qrState.svg)}`;
  });

  function clearTimers() {
    if (pollTimer !== null) {
      window.clearInterval(pollTimer);
      pollTimer = null;
    }
    if (tickTimer !== null) {
      window.clearInterval(tickTimer);
      tickTimer = null;
    }
  }

  function cancelAndClearSession(): Promise<void> {
    const prev = sessionKey;
    sessionKey = null;
    if (!prev) return Promise.resolve();
    return tgCancelAuth(prev).catch(() => {});
  }

  onDestroy(() => {
    destroyed = true;
    attemptId += 1;
    clearTimers();
    if (sessionKey && !completed) {
      const prev = sessionKey;
      sessionKey = null;
      void tgCancelAuth(prev).catch(() => {});
    }
  });

  function parseApiCreds(): { apiId: number; apiHash: string } | null {
    const rawId = apiIdInput.trim();
    const num = Number(rawId);
    const hash = apiHash.trim();
    if (
      !/^\d+$/.test(rawId) ||
      !Number.isSafeInteger(num) ||
      num <= 0 ||
      num > 2_147_483_647 ||
      hash.length < 8
    ) {
      errorMsg = t.auth.invalidApi;
      return null;
    }
    return { apiId: num, apiHash: hash };
  }

  async function refreshChannels(targetKey?: string, expectedAttempt?: number) {
    const key = targetKey ?? sessionKey;
    const myAttempt = expectedAttempt ?? attemptId;
    if (!key || destroyed || myAttempt !== attemptId) return;
    loadingChannels = true;
    errorMsg = null;
    try {
      const list = await tgListChannels(key);
      if (destroyed || myAttempt !== attemptId) return;
      channels = list;
    } catch (err) {
      if (destroyed || myAttempt !== attemptId) return;
      errorMsg = extractErrorMessage(err);
    } finally {
      if (!destroyed && myAttempt === attemptId) {
        loadingChannels = false;
      }
    }
  }

  async function enterChannelPhase(key: string, displayName: string | null, myAttempt: number) {
    if (destroyed || myAttempt !== attemptId) return;
    clearTimers();
    sessionKey = key;
    authorizedName = displayName;
    otpCode = '';
    password = '';
    channelSearch = '';
    newChannelTitle = 'TeleMount Vault';
    createdChannelId = null;
    phase = 'channel';
    await refreshChannels(key, myAttempt);
  }

  async function handleStartQr() {
    if (loading) return;
    const creds = parseApiCreds();
    if (!creds) return;
    const myAttempt = ++attemptId;
    clearTimers();
    loading = true;
    errorMsg = null;
    qrExpired = false;
    await cancelAndClearSession();
    if (destroyed || myAttempt !== attemptId) return;
    try {
      const started = await tgStartQrLogin({
        apiId: creds.apiId,
        apiHash: creds.apiHash,
        role,
        label: accountLabel.trim() || null,
      });
      if (destroyed || myAttempt !== attemptId) {
        void tgCancelAuth(started.sessionKey).catch(() => {});
        return;
      }
      const activeKey = started.sessionKey;
      sessionKey = activeKey;
      qrState = started;
      const calcLeft = () => {
        const expMs = started.expiresAt < 1e12 ? started.expiresAt * 1000 : started.expiresAt;
        return Math.max(0, Math.ceil((expMs - Date.now()) / 1000));
      };
      qrSecondsLeft = calcLeft();

      tickTimer = window.setInterval(() => {
        if (destroyed || myAttempt !== attemptId || sessionKey !== activeKey) {
          clearTimers();
          return;
        }
        qrSecondsLeft = calcLeft();
        if (qrSecondsLeft <= 0) {
          qrExpired = true;
          clearTimers();
          void cancelAndClearSession();
        }
      }, 1000);

      pollTimer = window.setInterval(async () => {
        if (destroyed || myAttempt !== attemptId || sessionKey !== activeKey || pollingInFlight) {
          return;
        }
        pollingInFlight = true;
        try {
          const st = await tgPollQrLogin(activeKey);
          if (destroyed || myAttempt !== attemptId || sessionKey !== activeKey) return;
          if (st.step === 'authorized') {
            await enterChannelPhase(st.sessionKey, st.accountLabel, myAttempt);
          } else if (st.step === 'password_required') {
            clearTimers();
            password = '';
            passwordHint = st.passwordHint;
            phase = 'password';
          } else if (st.step === 'expired') {
            qrExpired = true;
            clearTimers();
            void cancelAndClearSession();
          } else if (st.step === 'failed') {
            clearTimers();
            void cancelAndClearSession();
            errorMsg = st.error ?? 'QR login failed.';
          }
        } catch (err) {
          if (destroyed || myAttempt !== attemptId || sessionKey !== activeKey) return;
          clearTimers();
          void cancelAndClearSession();
          errorMsg = extractErrorMessage(err);
        } finally {
          pollingInFlight = false;
        }
      }, 2000);
    } catch (err) {
      if (destroyed || myAttempt !== attemptId) return;
      errorMsg = extractErrorMessage(err);
    } finally {
      if (!destroyed && myAttempt === attemptId) {
        loading = false;
      }
    }
  }

  async function handleSendPhone() {
    if (loading) return;
    const creds = parseApiCreds();
    if (!creds) return;
    const cleaned = phone.trim();
    if (cleaned.length < 6) {
      errorMsg = t.auth.phoneLabel;
      return;
    }
    const myAttempt = ++attemptId;
    clearTimers();
    loading = true;
    errorMsg = null;
    await cancelAndClearSession();
    if (destroyed || myAttempt !== attemptId) return;
    try {
      const st = await tgSendPhoneCode({
        apiId: creds.apiId,
        apiHash: creds.apiHash,
        phone: cleaned,
        role,
        label: accountLabel.trim() || null,
      });
      if (destroyed || myAttempt !== attemptId) {
        void tgCancelAuth(st.sessionKey).catch(() => {});
        return;
      }
      sessionKey = st.sessionKey;
      if (st.step === 'authorized') {
        await enterChannelPhase(st.sessionKey, st.accountLabel, myAttempt);
      } else {
        otpCode = '';
        phase = 'otp';
      }
    } catch (err) {
      if (destroyed || myAttempt !== attemptId) return;
      errorMsg = extractErrorMessage(err);
    } finally {
      if (!destroyed && myAttempt === attemptId) {
        loading = false;
      }
    }
  }

  async function handleVerifyOtp() {
    if (loading || !sessionKey || !otpCode.trim()) return;
    const myAttempt = attemptId;
    const activeKey = sessionKey;
    loading = true;
    errorMsg = null;
    try {
      const st = await tgVerifyPhoneCode(activeKey, otpCode.trim());
      if (destroyed || myAttempt !== attemptId || sessionKey !== activeKey) return;
      if (st.step === 'authorized') {
        await enterChannelPhase(st.sessionKey, st.accountLabel, myAttempt);
      } else if (st.step === 'password_required') {
        otpCode = '';
        password = '';
        passwordHint = st.passwordHint;
        phase = 'password';
      } else if (st.error) {
        errorMsg = st.error;
      }
    } catch (err) {
      if (destroyed || myAttempt !== attemptId) return;
      errorMsg = extractErrorMessage(err);
    } finally {
      if (!destroyed && myAttempt === attemptId) {
        loading = false;
      }
    }
  }

  async function handleVerifyPassword() {
    if (loading || !sessionKey || !password) return;
    const myAttempt = attemptId;
    const activeKey = sessionKey;
    loading = true;
    errorMsg = null;
    try {
      const st = await tgVerify2faPassword(activeKey, password);
      if (destroyed || myAttempt !== attemptId || sessionKey !== activeKey) return;
      if (st.step === 'authorized') {
        await enterChannelPhase(st.sessionKey, st.accountLabel, myAttempt);
      } else if (st.error) {
        errorMsg = st.error;
      }
    } catch (err) {
      if (destroyed || myAttempt !== attemptId) return;
      errorMsg = extractErrorMessage(err);
    } finally {
      if (!destroyed && myAttempt === attemptId) {
        loading = false;
      }
    }
  }

  async function pickChannelInternal(ch: ChannelSummary, myAttempt: number) {
    const activeKey = sessionKey;
    if (!activeKey) return;
    try {
      const acc = await tgSelectChannel({
        sessionKey: activeKey,
        channelId: ch.channelId,
        accessHash: ch.accessHash,
        title: ch.title,
      });
      completed = true;
      sessionKey = null;
      if (destroyed || myAttempt !== attemptId) return;
      onComplete(acc, ch);
    } catch (err) {
      if (destroyed || myAttempt !== attemptId) return;
      errorMsg = extractErrorMessage(err);
    }
  }

  async function handleCreateChannel() {
    if (loading || !sessionKey || !newChannelTitle.trim()) return;
    const myAttempt = attemptId;
    const activeKey = sessionKey;
    loading = true;
    errorMsg = null;
    try {
      const ch = await tgCreatePrivateChannel(activeKey, newChannelTitle.trim());
      if (destroyed || myAttempt !== attemptId) return;
      if (!channels.some((c) => c.channelId === ch.channelId)) {
        channels = [ch, ...channels];
      }
      createdChannelId = ch.channelId;
      newChannelTitle = '';
      await pickChannelInternal(ch, myAttempt);
    } catch (err) {
      if (destroyed || myAttempt !== attemptId) return;
      errorMsg = extractErrorMessage(err);
    } finally {
      if (!destroyed && myAttempt === attemptId) {
        loading = false;
      }
    }
  }

  async function handlePickChannel(ch: ChannelSummary) {
    if (loading || !sessionKey) return;
    const myAttempt = attemptId;
    loading = true;
    errorMsg = null;
    try {
      await pickChannelInternal(ch, myAttempt);
    } finally {
      if (!destroyed && myAttempt === attemptId) {
        loading = false;
      }
    }
  }

  function handleBackToCredentials() {
    attemptId += 1;
    clearTimers();
    void cancelAndClearSession();
    qrState = null;
    qrExpired = false;
    otpCode = '';
    password = '';
    passwordHint = null;
    authorizedName = null;
    channels = [];
    channelSearch = '';
    errorMsg = null;
    loading = false;
    loadingChannels = false;
    phase = 'credentials';
  }

  function switchMethod(m: 'qr' | 'phone') {
    if (authMethod === m) return;
    attemptId += 1;
    clearTimers();
    void cancelAndClearSession();
    qrState = null;
    qrExpired = false;
    otpCode = '';
    password = '';
    errorMsg = null;
    loading = false;
    phase = 'credentials';
    authMethod = m;
  }
</script>

<div class="space-y-4">
  {#if errorMsg}
    <div
      class="flex items-start gap-2 rounded-lg border border-rose-300/70 bg-rose-50 px-3 py-2 text-xs text-rose-800 dark:border-rose-800/80 dark:bg-rose-950/60 dark:text-rose-200"
      role="alert"
    >
      <Icon name="error" size={14} class="mt-0.5 text-rose-600 dark:text-rose-400" />
      <span>{errorMsg}</span>
    </div>
  {/if}

  {#if phase === 'credentials'}
    <div class="grid grid-cols-1 gap-3 sm:grid-cols-2">
      <label class="block space-y-1">
        <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
          {t.auth.apiIdLabel}
        </span>
        <input
          class="tm-input tabular-nums"
          type="text"
          inputmode="numeric"
          placeholder="12345678"
          bind:value={apiIdInput}
        />
      </label>
      <label class="block space-y-1">
        <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
          {t.auth.apiHashLabel}
        </span>
        <input
          class="tm-input font-mono text-xs"
          type="text"
          placeholder="0123456789abcdef…"
          bind:value={apiHash}
        />
      </label>
    </div>

    <p class="text-xs flex items-center gap-1.5 flex-wrap" style="color: var(--tm-text-muted);">
      <span>{t.auth.apiHelpPrefix}</span>
      <button
        type="button"
        class="inline-flex items-center gap-1 font-medium hover:underline cursor-pointer"
        style="color: var(--tm-accent);"
        onclick={() => openExternalUrl('https://my.telegram.org/apps')}
      >
        <span>{t.auth.apiHelpLink}</span>
        <Icon name="external" size={12} />
      </button>
    </p>

    {#if showLabelField}
      <label class="block space-y-1">
        <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
          {t.auth.accountLabelField}
        </span>
        <input
          class="tm-input"
          type="text"
          placeholder={t.auth.accountLabelPlaceholder}
          bind:value={accountLabel}
        />
      </label>
    {/if}

    <div
      class="inline-flex rounded-lg p-0.5 border"
      style="background-color: var(--tm-bg-subtle);"
      role="tablist"
    >
      <button
        type="button"
        role="tab"
        aria-selected={authMethod === 'qr'}
        class="px-3 py-1.5 text-xs font-medium rounded-md cursor-pointer transition-colors {authMethod === 'qr'
          ? 'bg-white text-slate-900 shadow-xs dark:bg-slate-800 dark:text-slate-100'
          : 'text-slate-600 dark:text-slate-400 hover:text-slate-900 dark:hover:text-slate-200'}"
        onclick={() => switchMethod('qr')}
      >
        {t.auth.qrTab}
      </button>
      <button
        type="button"
        role="tab"
        aria-selected={authMethod === 'phone'}
        class="px-3 py-1.5 text-xs font-medium rounded-md cursor-pointer transition-colors {authMethod === 'phone'
          ? 'bg-white text-slate-900 shadow-xs dark:bg-slate-800 dark:text-slate-100'
          : 'text-slate-600 dark:text-slate-400 hover:text-slate-900 dark:hover:text-slate-200'}"
        onclick={() => switchMethod('phone')}
      >
        {t.auth.phoneTab}
      </button>
    </div>

    {#if authMethod === 'qr'}
      <div class="tm-subtle rounded-xl p-4 flex flex-col sm:flex-row items-center gap-4">
        <div
          class="w-[184px] h-[184px] shrink-0 rounded-xl bg-white border border-slate-200 flex items-center justify-center overflow-hidden p-2"
        >
          {#if qrImgSrc && !qrExpired}
            <img src={qrImgSrc} alt="Telegram QR Login" class="w-full h-full object-contain" />
          {:else}
            <div class="text-center px-3 space-y-2 text-slate-500">
              <Icon name="key" size={24} class="mx-auto opacity-50" />
              <div class="text-xs leading-snug">
                {qrExpired ? t.auth.qrExpired : t.auth.startQr}
              </div>
            </div>
          {/if}
        </div>
        <div class="flex-1 space-y-2.5 text-center sm:text-left">
          <p class="text-xs leading-relaxed" style="color: var(--tm-text-secondary);">
            {t.auth.qrHint}
          </p>
          {#if qrImgSrc && !qrExpired}
            <div class="text-xs tabular-nums flex items-center justify-center sm:justify-start gap-2" style="color: var(--tm-text-muted);">
              <span class="w-2 h-2 rounded-full bg-sky-500 animate-pulse"></span>
              <span>{t.auth.waitingScan}</span>
              <span>•</span>
              <span>{fmt(t.auth.qrExpiresIn, { secs: qrSecondsLeft })}</span>
            </div>
          {/if}
          <div class="flex items-center justify-center sm:justify-start gap-2 pt-1">
            <button
              type="button"
              class="tm-btn tm-btn-primary"
              disabled={loading}
              onclick={handleStartQr}
            >
              <Icon name="refresh" size={14} />
              <span>{qrState ? t.auth.refreshQr : t.auth.startQr}</span>
            </button>
          </div>
        </div>
      </div>
    {:else}
      <div class="tm-subtle rounded-xl p-4 space-y-3">
        <label class="block space-y-1">
          <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
            {t.auth.phoneLabel}
          </span>
          <input
            class="tm-input tabular-nums"
            type="tel"
            placeholder={t.auth.phonePlaceholder}
            bind:value={phone}
            onkeydown={(e) => {
              if (e.key === 'Enter') void handleSendPhone();
            }}
          />
        </label>
        <button
          type="button"
          class="tm-btn tm-btn-primary"
          disabled={loading}
          onclick={handleSendPhone}
        >
          <span>{loading ? t.auth.connecting : t.auth.sendCode}</span>
        </button>
      </div>
    {/if}
  {:else if phase === 'otp'}
    <div class="tm-subtle rounded-xl p-4 space-y-3">
      <label class="block space-y-1">
        <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
          {t.auth.otpLabel}
        </span>
        <input
          class="tm-input tabular-nums tracking-widest text-base max-w-[200px]"
          type="text"
          inputmode="numeric"
          placeholder={t.auth.otpPlaceholder}
          bind:value={otpCode}
          onkeydown={(e) => {
            if (e.key === 'Enter') handleVerifyOtp();
          }}
        />
      </label>
      <div class="flex items-center gap-2">
        <button
          type="button"
          class="tm-btn tm-btn-primary"
          disabled={loading || !otpCode.trim()}
          onclick={handleVerifyOtp}
        >
          {t.auth.verifyCode}
        </button>
        <button
          type="button"
          class="tm-btn tm-btn-ghost"
          onclick={handleBackToCredentials}
        >
          {t.common.back}
        </button>
      </div>
    </div>
  {:else if phase === 'password'}
    <div class="tm-subtle rounded-xl p-4 space-y-3">
      <div>
        <div class="text-sm font-semibold">{t.auth.passwordTitle}</div>
        <p class="text-xs mt-0.5" style="color: var(--tm-text-muted);">{t.auth.passwordDesc}</p>
        {#if passwordHint}
          <p class="text-xs mt-1 font-medium" style="color: var(--tm-accent);">
            {fmt(t.auth.passwordHint, { hint: passwordHint })}
          </p>
        {/if}
      </div>
      <label class="block space-y-1">
        <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
          {t.auth.passwordLabel}
        </span>
        <input
          class="tm-input"
          type="password"
          placeholder={t.auth.passwordPlaceholder}
          bind:value={password}
          onkeydown={(e) => {
            if (e.key === 'Enter') handleVerifyPassword();
          }}
        />
      </label>
      <div class="flex items-center gap-2">
        <button
          type="button"
          class="tm-btn tm-btn-primary"
          disabled={loading || !password}
          onclick={handleVerifyPassword}
        >
          <Icon name="lock" size={14} />
          <span>{t.auth.verifyPassword}</span>
        </button>
        <button
          type="button"
          class="tm-btn tm-btn-ghost"
          onclick={handleBackToCredentials}
        >
          {t.common.back}
        </button>
      </div>
    </div>
  {:else if phase === 'channel'}
    <div class="space-y-3">
      <div class="flex items-center justify-between gap-2 flex-wrap">
        <div>
          <div class="text-sm font-semibold">{t.auth.channelTitle}</div>
          <p class="text-xs" style="color: var(--tm-text-muted);">{t.auth.channelDesc}</p>
        </div>
        <div class="flex items-center gap-2 flex-wrap">
          {#if authorizedName}
            <span
              class="inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-medium bg-emerald-500/12 text-emerald-700 dark:text-emerald-300 border border-emerald-500/25"
            >
              <Icon name="check" size={12} />
              <span>{fmt(t.auth.authorizedAs, { name: authorizedName })}</span>
            </span>
          {/if}
          <button
            type="button"
            class="tm-btn tm-btn-ghost !py-1 !px-2.5 text-xs"
            disabled={loading}
            onclick={handleBackToCredentials}
          >
            {t.auth.switchAccount}
          </button>
        </div>
      </div>

      <div class="flex gap-2">
        <input
          class="tm-input"
          type="text"
          placeholder={t.auth.newChannelPlaceholder}
          bind:value={newChannelTitle}
        />
        <button
          type="button"
          class="tm-btn tm-btn-primary"
          disabled={loading || !newChannelTitle.trim()}
          onclick={handleCreateChannel}
        >
          <Icon name="plus" size={14} />
          <span>{t.auth.createChannel}</span>
        </button>
      </div>

      <div class="flex items-center justify-between gap-2 flex-wrap">
        <div class="relative flex-1 min-w-[200px]">
          <Icon
            name="search"
            size={14}
            class="absolute left-3 top-1/2 -translate-y-1/2 pointer-events-none opacity-60"
          />
          <input
            class="tm-input !pl-8 !pr-8 text-xs"
            type="text"
            placeholder={t.auth.searchChannelsPlaceholder}
            bind:value={channelSearch}
          />
          {#if channelSearch}
            <button
              type="button"
              class="absolute right-2.5 top-1/2 -translate-y-1/2 cursor-pointer opacity-60 hover:opacity-100"
              aria-label={t.common.close}
              onclick={() => (channelSearch = '')}
            >
              <Icon name="close" size={13} />
            </button>
          {/if}
        </div>
        <div class="flex items-center gap-2 shrink-0">
          <span class="text-xs tabular-nums" style="color: var(--tm-text-muted);">
            {fmt(t.auth.channelCount, {
              shown: filteredChannels.length,
              total: channels.length,
            })}
          </span>
          <button
            type="button"
            class="tm-btn tm-btn-secondary !py-1.5 !px-2.5 text-xs"
            disabled={loadingChannels || loading}
            onclick={() => void refreshChannels()}
          >
            <Icon name="refresh" size={13} class={loadingChannels ? 'animate-spin' : ''} />
            <span>{t.common.refresh}</span>
          </button>
        </div>
      </div>

      <div
        class="rounded-xl border max-h-72 overflow-y-auto divide-y"
        style="background-color: var(--tm-bg-elevated);"
      >
        {#if loadingChannels}
          <div class="p-4 text-xs text-center flex items-center justify-center gap-2" style="color: var(--tm-text-muted);">
            <Icon name="refresh" size={13} class="animate-spin" />
            <span>{t.auth.loadingChannels}</span>
          </div>
        {:else if channels.length === 0}
          <div class="p-4 text-xs text-center" style="color: var(--tm-text-muted);">
            {t.auth.noChannels}
          </div>
        {:else if filteredChannels.length === 0}
          <div class="p-4 text-xs text-center" style="color: var(--tm-text-muted);">
            {t.auth.noMatchingChannels}
          </div>
        {:else}
          {#each filteredChannels as ch (ch.channelId)}
            <div
              class="flex items-center justify-between gap-3 px-3.5 py-2.5 {createdChannelId === ch.channelId
                ? 'bg-sky-500/10 ring-1 ring-inset ring-sky-500/40'
                : !ch.canPost
                  ? 'opacity-65'
                  : ''}"
            >
              <div class="min-w-0">
                <div class="flex items-center gap-1.5 flex-wrap">
                  <span class="text-sm font-medium truncate">{ch.title}</span>
                  {#if ch.isPrivate}
                    <span
                      class="rounded px-1.5 py-0.5 text-[11px] font-medium"
                      style="background-color: var(--tm-bg-subtle); color: var(--tm-text-secondary);"
                    >
                      {t.auth.privateBadge}
                    </span>
                  {/if}
                  {#if ch.isMegagroup}
                    <span
                      class="rounded px-1.5 py-0.5 text-[11px] font-medium"
                      style="background-color: var(--tm-bg-subtle); color: var(--tm-text-secondary);"
                    >
                      {t.auth.groupBadge}
                    </span>
                  {/if}
                  {#if !ch.canPost}
                    <span
                      class="rounded px-1.5 py-0.5 text-[11px] font-medium bg-amber-500/15 text-amber-800 dark:text-amber-300 border border-amber-500/25"
                    >
                      {t.auth.readOnlyBadge}
                    </span>
                  {/if}
                  {#if ch.hasSnapshot}
                    <span
                      class="rounded px-1.5 py-0.5 text-[11px] font-medium bg-sky-500/12 text-sky-700 dark:text-sky-300 border border-sky-500/25"
                    >
                      {t.auth.hasSnapshotBadge}
                    </span>
                  {/if}
                </div>
                <div class="text-xs tabular-nums" style="color: var(--tm-text-muted);">
                  ID: {ch.channelId}
                </div>
              </div>
              <button
                type="button"
                class="tm-btn tm-btn-secondary !py-1.5 !px-3 shrink-0"
                disabled={loading || !ch.canPost}
                title={!ch.canPost ? t.auth.readOnlyBadge : undefined}
                onclick={() => handlePickChannel(ch)}
              >
                {t.auth.selectChannelBtn}
              </button>
            </div>
          {/each}
        {/if}
      </div>
    </div>
  {/if}
</div>
