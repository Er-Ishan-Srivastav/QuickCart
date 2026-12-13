import React from 'react';

export function QuickCartLogoMark({ size = 40 }) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 64 64"
      fill="none"
      xmlns="http://www.w3.org/2000/svg"
      style={{ flexShrink: 0, filter: 'drop-shadow(0 4px 12px rgba(16,185,129,0.35))' }}
    >
      <defs>
        <linearGradient id="qcLogoGrad" x1="0%" y1="0%" x2="100%" y2="100%">
          <stop offset="0%" stopColor="#10b981" />
          <stop offset="52%" stopColor="#06b6d4" />
          <stop offset="100%" stopColor="#6366f1" />
        </linearGradient>
      </defs>
      <rect width="64" height="64" rx="16" fill="url(#qcLogoGrad)" />
      {/* Speed lines */}
      <line x1="7" y1="26" x2="15" y2="26" stroke="rgba(255,255,255,0.75)" strokeWidth="2.6" strokeLinecap="round" />
      <line x1="9" y1="33" x2="16" y2="33" stroke="rgba(255,255,255,0.55)" strokeWidth="2.4" strokeLinecap="round" />
      {/* Shopping Cart */}
      <path
        d="M14 19H21L26.5 41H47.5L52.5 26H25"
        stroke="#FFFFFF"
        strokeWidth="3.8"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <circle cx="29" cy="49.5" r="3.6" fill="#FFFFFF" />
      <circle cx="45.5" cy="49.5" r="3.6" fill="#FFFFFF" />
      {/* Express Lightning Bolt */}
      <path
        d="M39.5 11L32.5 22.5H38.5L35.5 32.5L45 19.5H39L39.5 11Z"
        fill="#FDE047"
        stroke="#78350F"
        strokeWidth="0.9"
        strokeLinejoin="round"
      />
    </svg>
  );
}

const CATEGORIES = [
  { label: 'Fresh Produce', color: '#34d399', bg: 'rgba(16,185,129,0.14)', border: 'rgba(16,185,129,0.35)' },
  { label: 'Dairy & Bakery', color: '#67e8f9', bg: 'rgba(6,182,212,0.14)', border: 'rgba(6,182,212,0.35)' },
  { label: 'Tea & Snacks', color: '#fcd34d', bg: 'rgba(245,158,11,0.15)', border: 'rgba(245,158,11,0.38)' },
  { label: '20 Dark Stores', color: '#c7d2fe', bg: 'rgba(99,102,241,0.16)', border: 'rgba(99,102,241,0.38)' },
  { label: '2,000 SKUs Live', color: '#f9a8d4', bg: 'rgba(236,72,153,0.14)', border: 'rgba(236,72,153,0.35)' },
];

export function QuickCartHeroBanner() {
  return (
    <div className="qc-hero-banner">
      <div className="qc-hero-copy">
        <div className="qc-hero-eyebrow">
          <span className="qc-bolt-badge">⚡ 10-MIN EXPRESS PROMISE</span>
          <span className="qc-region-tag">NAVI MUMBAI DARK-STORE MESH</span>
        </div>
        <div className="qc-hero-title">
          Instant Grocery Fulfillment, Live Inventory &amp; Autonomous Fleet Dispatch
        </div>
        <div className="qc-hero-pills">
          {CATEGORIES.map((c) => (
            <span
              key={c.label}
              className="qc-cat-pill"
              style={{ color: c.color, background: c.bg, borderColor: c.border }}
            >
              {c.label}
            </span>
          ))}
        </div>
      </div>

      {/* Animated Quick-Commerce Visual: Dark Store Hub -> Express Scooter Rider -> Doorstep */}
      <div className="qc-hero-graphic" aria-hidden="true">
        <svg viewBox="0 0 470 116" width="100%" height="116" xmlns="http://www.w3.org/2000/svg">
          <defs>
            <linearGradient id="qcRoadGrad" x1="0%" y1="0%" x2="100%" y2="0%">
              <stop offset="0%" stopColor="#10b981" />
              <stop offset="50%" stopColor="#06b6d4" />
              <stop offset="100%" stopColor="#818cf8" />
            </linearGradient>
            <linearGradient id="qcStoreRoof" x1="0%" y1="0%" x2="100%" y2="0%">
              <stop offset="0%" stopColor="#10b981" />
              <stop offset="100%" stopColor="#06b6d4" />
            </linearGradient>
          </defs>

          {/* Express Route Arc & Animated Pulse */}
          <path
            d="M 96 76 Q 235 28 378 76"
            fill="none"
            stroke="rgba(99,132,209,0.22)"
            strokeWidth="3"
            strokeDasharray="6 6"
          />
          <path
            d="M 96 76 Q 235 28 378 76"
            fill="none"
            stroke="url(#qcRoadGrad)"
            strokeWidth="3"
            strokeDasharray="10 12"
            strokeLinecap="round"
          >
            <animate attributeName="stroke-dashoffset" from="44" to="0" dur="1.6s" repeatCount="indefinite" />
          </path>
          {/* Baseline Road */}
          <line x1="20" y1="96" x2="450" y2="96" stroke="rgba(148,163,184,0.2)" strokeWidth="2" strokeLinecap="round" />

          {/* LEFT: Dark Store Micro-Fulfillment Hub */}
          <g transform="translate(22, 34)">
            <rect x="0" y="18" width="74" height="44" rx="8" fill="#0f1b35" stroke="#10b981" strokeWidth="1.8" />
            {/* Awning */}
            <path d="M -3 18 L 6 6 H 68 L 77 18 Z" fill="url(#qcStoreRoof)" />
            <line x1="18" y1="6" x2="15" y2="18" stroke="rgba(6,10,21,0.35)" strokeWidth="2" />
            <line x1="37" y1="6" x2="37" y2="18" stroke="rgba(6,10,21,0.35)" strokeWidth="2" />
            <line x1="56" y1="6" x2="59" y2="18" stroke="rgba(6,10,21,0.35)" strokeWidth="2" />
            {/* Crate Shelves / Door */}
            <rect x="10" y="28" width="18" height="14" rx="3" fill="rgba(16,185,129,0.25)" stroke="#34d399" strokeWidth="1" />
            <rect x="34" y="28" width="30" height="34" rx="3" fill="rgba(6,182,212,0.18)" stroke="#38bdf8" strokeWidth="1" />
            <text x="37" y="76" textAnchor="middle" fill="#6ee7b7" fontSize="10" fontWeight="700" fontFamily="Segoe UI, sans-serif">
              DARK STORE
            </text>
          </g>

          {/* CENTER: Express Delivery Scooter + Insulated Grocery Box */}
          <g transform="translate(186, 42)">
            {/* Speed streaks */}
            <line x1="-22" y1="22" x2="-4" y2="22" stroke="#fcd34d" strokeWidth="2.4" strokeLinecap="round" opacity="0.85" />
            <line x1="-16" y1="30" x2="-2" y2="30" stroke="#38bdf8" strokeWidth="2" strokeLinecap="round" opacity="0.7" />
            {/* Grocery Box with Lightning Bolt */}
            <rect x="4" y="10" width="28" height="24" rx="5" fill="#10b981" stroke="#a7f3d0" strokeWidth="1.4" />
            <path d="M 19 14 L 14 22 H 18.5 L 16.5 29 L 23 20.5 H 18.5 Z" fill="#fde047" />
            {/* Rider & Scooter Chassis */}
            <circle cx="48" cy="11" r="6.5" fill="#38bdf8" stroke="#e0f2fe" strokeWidth="1.4" />
            <path d="M 38 24 L 48 18 L 60 28" stroke="#c7d2fe" strokeWidth="3.5" strokeLinecap="round" strokeLinejoin="round" fill="none" />
            <path d="M 10 38 H 58 L 66 24 H 73" stroke="#f8fafc" strokeWidth="3.2" strokeLinecap="round" strokeLinejoin="round" fill="none" />
            <path d="M 52 38 Q 62 38 66 44" stroke="#06b6d4" strokeWidth="3.2" strokeLinecap="round" fill="none" />
            {/* Wheels */}
            <circle cx="22" cy="46" r="8" fill="#0b1326" stroke="#34d399" strokeWidth="2.6" />
            <circle cx="22" cy="46" r="2.5" fill="#fde047" />
            <circle cx="66" cy="46" r="8" fill="#0b1326" stroke="#38bdf8" strokeWidth="2.6" />
            <circle cx="66" cy="46" r="2.5" fill="#fde047" />
            {/* Floating SLA Badge */}
            <rect x="14" y="-28" width="76" height="20" rx="10" fill="rgba(245,158,11,0.18)" stroke="#f59e0b" strokeWidth="1.2" />
            <text x="52" y="-14" textAnchor="middle" fill="#fde047" fontSize="10.5" fontWeight="800" fontFamily="Consolas, monospace">
              ⚡ &lt;10m ETA
            </text>
          </g>

          {/* RIGHT: Customer Doorstep Pin + Grocery Basket */}
          <g transform="translate(382, 30)">
            {/* Radar Pulse */}
            <circle cx="28" cy="36" r="26" fill="none" stroke="#818cf8" strokeWidth="1.5" opacity="0.45">
              <animate attributeName="r" values="18;32;18" dur="2.6s" repeatCount="indefinite" />
              <animate attributeName="opacity" values="0.6;0.08;0.6" dur="2.6s" repeatCount="indefinite" />
            </circle>
            {/* House / Doorstep */}
            <path d="M 6 36 L 28 16 L 50 36 V 64 H 6 Z" fill="#131e3b" stroke="#818cf8" strokeWidth="1.8" strokeLinejoin="round" />
            <rect x="21" y="44" width="14" height="20" rx="2.5" fill="rgba(129,140,248,0.32)" stroke="#c7d2fe" strokeWidth="1" />
            {/* Mini Grocery Bag Icon */}
            <rect x="38" y="45" width="14" height="17" rx="3" fill="#f59e0b" stroke="#fef3c7" strokeWidth="1.1" />
            <path d="M 41 45 C 41 40 49 40 49 45" fill="none" stroke="#fef3c7" strokeWidth="1.3" />
            <text x="28" y="80" textAnchor="middle" fill="#c7d2fe" fontSize="10" fontWeight="700" fontFamily="Segoe UI, sans-serif">
              DOORSTEP
            </text>
          </g>
        </svg>
      </div>
    </div>
  );
}
