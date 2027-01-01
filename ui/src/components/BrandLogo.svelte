<script lang="ts">
  let { size = 32 }: { size?: number } = $props();
</script>

<svg
  xmlns="http://www.w3.org/2000/svg"
  width={size}
  height={size}
  viewBox="0 0 64 64"
  class="shrink-0"
  aria-label="TeleMount"
>
  <defs>
    <linearGradient id="tm-logo-bg" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" stop-color="#06B6D4" />
      <stop offset="52%" stop-color="#2563EB" />
      <stop offset="100%" stop-color="#1E3A8A" />
    </linearGradient>
  </defs>
  <rect width="64" height="64" rx="15" fill="url(#tm-logo-bg)" />
  <path d="M34 52 43.5 35.8q1-1.5 2 0L55 50.2Q56 52 54 52Z" fill="#CFEAFF" />
  <path d="M10 52q-2 0-1-1.8L23.5 25.8q1.2-2 2.5 0L40.5 50.2q1 1.8-1 1.8Z" fill="#FFFFFF" />
  <path d="M24.8 25q.6 0 1.2.8L40.5 50.2q1 1.8-1 1.8H29.5L25.2 42.2 27.5 36.5Z" fill="#B9E1FF" />
  <path d="M51.6 12.1q1.2-.6.5.6l-6.8 14.3q-.6 1.2-1-.1L43 20.5l-6.4-2q-1.4-.5.1-1Z" fill="#FFFFFF" />
</svg>
