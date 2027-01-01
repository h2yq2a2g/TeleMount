import type { ThemeMode } from './types';

export type ToastTone = 'info' | 'success' | 'warning' | 'error';

export interface ToastItem {
  id: number;
  tone: ToastTone;
  message: string;
}

const THEME_STORAGE_KEY = 'tm-theme';

export function loadSavedTheme(): ThemeMode {
  try {
    const raw = localStorage.getItem(THEME_STORAGE_KEY);
    if (raw === 'light' || raw === 'dark' || raw === 'auto') return raw;
  } catch {
    // ignore storage failures
  }
  return 'auto';
}

export function applyTheme(mode: ThemeMode): void {
  try {
    localStorage.setItem(THEME_STORAGE_KEY, mode);
  } catch {
    // ignore
  }
  const prefersDark =
    typeof window !== 'undefined' &&
    window.matchMedia('(prefers-color-scheme: dark)').matches;
  const dark = mode === 'dark' || (mode === 'auto' && prefersDark);
  if (typeof document !== 'undefined') {
    document.documentElement.classList.toggle('dark', dark);
    document.documentElement.dataset.theme = dark ? 'dark' : 'light';
  }
}

export function nextTheme(mode: ThemeMode): ThemeMode {
  if (mode === 'auto') return 'light';
  if (mode === 'light') return 'dark';
  return 'auto';
}

let nextToastId = 1;

export const toasts = $state<ToastItem[]>([]);

export function pushToast(message: string, tone: ToastTone = 'info', durationMs = 4200): void {
  const id = nextToastId++;
  toasts.push({ id, tone, message });
  if (toasts.length > 4) {
    toasts.splice(0, toasts.length - 4);
  }
  if (durationMs > 0 && typeof window !== 'undefined') {
    window.setTimeout(() => dismissToast(id), durationMs);
  }
}

export function dismissToast(id: number): void {
  const idx = toasts.findIndex((item) => item.id === id);
  if (idx >= 0) toasts.splice(idx, 1);
}
