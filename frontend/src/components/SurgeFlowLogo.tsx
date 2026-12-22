export function SurgeFlowLogo({ size = 38 }: { size?: number }) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 40 40"
      fill="none"
      xmlns="http://www.w3.org/2000/svg"
      aria-hidden="true"
    >
      <defs>
        <linearGradient id="sf-bg" x1="4" y1="4" x2="36" y2="36" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#1E2430" />
          <stop offset="100%" stopColor="#11141B" />
        </linearGradient>
        <linearGradient id="sf-bolt" x1="12" y1="8" x2="30" y2="32" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#FF8A2B" />
          <stop offset="100%" stopColor="#FF4D00" />
        </linearGradient>
      </defs>

      {/* Matte Carbon Squircle Badge */}
      <rect x="2" y="2" width="36" height="36" rx="11" fill="url(#sf-bg)" />
      <rect
        x="2.5"
        y="2.5"
        width="35"
        height="35"
        rx="10.5"
        stroke="rgba(255,255,255,0.14)"
      />

      {/* Streaming Flow Arc (City Mobility) */}
      <path
        d="M9 27C12.5 27 14 23 17.5 23C21 23 22 27 25.5 27C28 27 29.5 25.5 31 23.5"
        stroke="rgba(255,255,255,0.28)"
        strokeWidth="2.2"
        strokeLinecap="round"
      />

      {/* Electric Surge Peak / Bolt */}
      <path
        d="M22.2 8.5L13.5 21H20.2L17.8 31.5L27.5 18.2H20.6L22.2 8.5Z"
        fill="url(#sf-bolt)"
      />

      {/* Live Node Dot */}
      <circle cx="30" cy="11" r="2.6" fill="#10B981" stroke="#141820" strokeWidth="1.2" />
    </svg>
  );
}
