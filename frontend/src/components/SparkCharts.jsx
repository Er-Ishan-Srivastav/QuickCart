/* QC_FONT_SCALE_V1 */
import React, { useState } from 'react';

export function LiveAreaChart({ data, valueKey, color = '#6366f1', unit = '', height = 142 }) {
  const [hoverIdx, setHoverIdx] = useState(null);
  const safe = data.length ? data : [{ t: 'now', [valueKey]: 0 }];
  const vals = safe.map((d) => Number(d[valueKey] || 0));
  const maxVal = Math.max(1, ...vals);
  const w = 480;
  const h = height;
  const padX = 10;
  const padY = 16;
  const step = safe.length > 1 ? (w - padX * 2) / (safe.length - 1) : 0;

  const coords = vals.map((v, i) => ({
    x: padX + i * step,
    y: h - padY - (v / maxVal) * (h - padY * 2),
    v,
    t: safe[i]?.t || '',
  }));

  const linePath = `M ${coords.map((c) => `${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(' L ')}`;
  const areaPath = `${linePath} L ${(padX + (safe.length - 1) * step).toFixed(1)},${h - padY} L ${padX},${h - padY} Z`;
  const active = hoverIdx !== null && coords[hoverIdx] ? coords[hoverIdx] : coords[coords.length - 1];
  const peak = Math.max(...vals);
  const gradId = `grad-${valueKey}-${color.replace('#', '')}`;

  return (
    <div className="chart-box" onMouseLeave={() => setHoverIdx(null)}>
      <div style={{ display: 'flex', justifyContent: 'space-between', marginBottom: 8, fontSize: 14 }}>
        <span style={{ color: '#a9b9d9' }}>
          {hoverIdx !== null ? `@ ${active.t}: ` : 'Live: '}
          <b style={{ color: '#f3f6ff', fontFamily: 'JetBrains Mono' }}>{active.v}{unit}</b>
        </span>
        <span style={{ color: '#6c80a6' }}>
          Peak: <b style={{ color: '#a9b9d9', fontFamily: 'JetBrains Mono' }}>{peak}{unit}</b>
        </span>
      </div>
      <svg viewBox={`0 0 ${w} ${h}`} role="img" aria-label={`Live ${valueKey} trend`}>
        <defs>
          <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor={color} stopOpacity="0.44" />
            <stop offset="100%" stopColor={color} stopOpacity="0.02" />
          </linearGradient>
        </defs>
        {[0.25, 0.5, 0.75].map((f) => (
          <line
            key={f}
            x1={padX}
            x2={w - padX}
            y1={padY + f * (h - padY * 2)}
            y2={padY + f * (h - padY * 2)}
            stroke="rgba(99,132,209,0.16)"
            strokeDasharray="3 5"
            strokeWidth="1"
          />
        ))}
        {safe.length > 1 && <path d={areaPath} fill={`url(#${gradId})`} />}
        <path d={linePath} fill="none" stroke={color} strokeWidth="2.4" strokeLinecap="round" strokeLinejoin="round" />

        {active && (
          <>
            <line x1={active.x} x2={active.x} y1={padY} y2={h - padY} stroke={color} strokeOpacity="0.35" strokeDasharray="2 3" />
            <circle cx={active.x} cy={active.y} r="5" fill={color} stroke="#050811" strokeWidth="2" />
          </>
        )}

        {/* Interactive hover hit zones */}
        {coords.map((c, idx) => (
          <rect
            key={idx}
            x={Math.max(0, c.x - Math.max(8, step / 2))}
            y={0}
            width={Math.max(16, step || 24)}
            height={h}
            fill="transparent"
            style={{ cursor: 'crosshair' }}
            onMouseEnter={() => setHoverIdx(idx)}
          />
        ))}
      </svg>
    </div>
  );
}

export function OutcomeDonutChart({ metrics }) {
  const segments = [
    { label: 'Accepted / Active', value: Number(metrics?.orders_accepted || 0), color: '#6366f1' },
    { label: 'Delivered', value: Number(metrics?.orders_delivered || 0), color: '#10b981' },
    { label: 'Rejected (Stock)', value: Number(metrics?.orders_rejected_inventory || 0), color: '#f59e0b' },
    { label: 'Rejected (Climate)', value: Number(metrics?.orders_rejected_climate || 0), color: '#f43f5e' },
    { label: 'Cancelled', value: Number(metrics?.orders_cancelled || 0), color: '#06b6d4' },
  ];
  const total = Math.max(1, segments.reduce((s, x) => s + x.value, 0));
  const r = 46;
  const circ = 2 * Math.PI * r;
  let offset = 0;

  return (
    <div style={{ display: 'grid', gridTemplateColumns: '132px 1fr', gap: 16, alignItems: 'center' }}>
      <svg viewBox="0 0 120 120" width="128" height="128" role="img" aria-label="Order workflow outcome breakdown">
        <circle cx="60" cy="60" r={r} fill="none" stroke="rgba(99,132,209,0.14)" strokeWidth="14" />
        {segments.map((seg) => {
          const frac = seg.value / total;
          const len = frac * circ;
          const dashOffset = -offset;
          offset += len;
          if (seg.value <= 0) return null;
          return (
            <circle
              key={seg.label}
              cx="60"
              cy="60"
              r={r}
              fill="none"
              stroke={seg.color}
              strokeWidth="14"
              strokeDasharray={`${len} ${circ - len}`}
              strokeDashoffset={dashOffset}
              transform="rotate(-90 60 60)"
              style={{ transition: 'stroke-dasharray 0.5s ease' }}
            />
          );
        })}
        <text x="60" y="57" textAnchor="middle" fill="#f3f6ff" fontSize="18" fontWeight="800" fontFamily="Plus Jakarta Sans">
          {segments.reduce((s, x) => s + x.value, 0)}
        </text>
        <text x="60" y="72" textAnchor="middle" fill="#6c80a6" fontSize="8.5" fontWeight="700">
          EVENTS
        </text>
      </svg>

      <div style={{ display: 'flex', flexDirection: 'column', gap: 7 }}>
        {segments.map((s) => (
          <div key={s.label} style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', fontSize: 14 }}>
            <span style={{ display: 'inline-flex', alignItems: 'center', gap: 7, color: '#a9b9d9' }}>
              <i style={{ width: 8, height: 8, borderRadius: '50%', background: s.color, display: 'inline-block' }} />
              {s.label}
            </span>
            <b className="mono">{s.value}</b>
          </div>
        ))}
      </div>
    </div>
  );
}

export function FleetMap({ stores, riders, inventoryHealth = [], climate }) {
  const [selected, setSelected] = useState(null);
  const isRaining = climate?.mode === 'monsoon_rain' || climate?.mode === 'severe_storm';
  const isStorm = climate?.mode === 'severe_storm';

  const healthByStore = Object.fromEntries(inventoryHealth.map((h) => [h.store_id, h]));

  const pts = [
    ...stores.map((x) => ({
      id: x.store_id,
      name: x.store_name || x.store_id,
      lat: Number(x.latitude),
      lon: Number(x.longitude),
      type: 'store',
      health: healthByStore[x.store_id],
    })),
    ...riders.map((x) => ({
      id: x.rider_id,
      name: `${x.rider_id} (${x.status || 'available'})`,
      lat: Number(x.lat),
      lon: Number(x.lon),
      speed: x.speed_kmph,
      order: x.assigned_order_id,
      type: x.status === 'assigned' ? 'assigned' : 'rider',
    })),
  ].filter((p) => Number.isFinite(p.lat) && Number.isFinite(p.lon));

  if (!pts.length) {
    return <div className="empty-state">Waiting for dark-store and rider coordinates.</div>;
  }

  const minLat = Math.min(...pts.map((x) => x.lat)) - 0.012;
  const maxLat = Math.max(...pts.map((x) => x.lat)) + 0.012;
  const minLon = Math.min(...pts.map((x) => x.lon)) - 0.012;
  const maxLon = Math.max(...pts.map((x) => x.lon)) + 0.012;

  const xy = (p) => ({
    x: 24 + ((p.lon - minLon) / (maxLon - minLon || 1)) * 512,
    y: 22 + ((maxLat - p.lat) / (maxLat - minLat || 1)) * 224,
  });

  return (
    <div className="chart-box">
      <svg viewBox="0 0 560 270" role="img" aria-label="Interactive MMR dark-store radar and rider plot">
        <defs>
          <pattern id="radarGrid" width="28" height="28" patternUnits="userSpaceOnUse">
            <path d="M 28 0 L 0 0 0 28" fill="none" stroke="rgba(99,132,209,0.14)" strokeWidth="0.8" />
          </pattern>
        </defs>
        <rect width="560" height="270" rx="10" fill={isStorm ? '#130b19' : '#081020'} />
        <rect width="560" height="270" rx="10" fill="url(#radarGrid)" />

        {/* Live animated monsoon rain streaks when weather mode is active */}
        {isRaining &&
          Array.from({ length: isStorm ? 26 : 14 }).map((_, idx) => (
            <line
              key={idx}
              x1={(idx * 27) % 560}
              y1={0}
              x2={((idx * 27) % 560) - 8}
              y2={22}
              stroke={isStorm ? '#fb7185' : '#38bdf8'}
              strokeWidth="1.3"
              strokeOpacity="0.45"
              className="rain-streak"
              style={{ animationDelay: `${(idx % 7) * 0.17}s` }}
            />
          ))}

        {pts.map((p) => {
          const q = xy(p);
          const fill = p.type === 'store' ? '#818cf8' : p.type === 'assigned' ? '#f59e0b' : '#10b981';
          const isSel = selected?.id === p.id;
          return (
            <g key={`${p.type}-${p.id}`} style={{ cursor: 'pointer' }} onClick={() => setSelected(p)}>
              {p.type === 'store' && (
                <>
                  <circle cx={q.x} cy={q.y} r="10" fill="rgba(129,140,248,0.14)" />
                  <circle cx={q.x} cy={q.y} r="6" fill="none" stroke={isStorm ? '#f43f5e' : '#818cf8'} strokeWidth="1.2" className="radar-ring" />
                </>
              )}
              <circle
                cx={q.x}
                cy={q.y}
                r={isSel ? 7.5 : p.type === 'store' ? 5.2 : 3.8}
                fill={fill}
                stroke={isSel ? '#ffffff' : '#050811'}
                strokeWidth={isSel ? 2.2 : 1.5}
              />
              <title>{`${p.name} · (${p.lat.toFixed(4)}, ${p.lon.toFixed(4)})`}</title>
            </g>
          );
        })}
      </svg>

      {selected && (
        <div className="map-popover">
          <div>
            <b className="mono">{selected.name}</b>
            <div style={{ fontSize: 13, color: '#9fb1d1', marginTop: 2 }}>
              {selected.type === 'store'
                ? `Coverage: ${selected.health?.stock_coverage_pct ?? '—'}% · Low SKUs: ${selected.health?.low_stock_skus ?? 0} · OOS: ${selected.health?.out_of_stock_skus ?? 0}`
                : `Speed: ${Number(selected.speed || 0).toFixed(1)} km/h · Order: ${selected.order || 'Idle'}`}
            </div>
          </div>
          <button className="icon-btn" style={{ padding: '4px 8px', fontSize: 13 }} onClick={() => setSelected(null)}>
            Close
          </button>
        </div>
      )}

      <div className="map-legend">
        <span><i style={{ background: '#818cf8' }} /> Dark Stores ({stores.length})</span>
        <span><i style={{ background: '#10b981' }} /> Available Riders ({riders.filter((r) => r.status !== 'assigned').length})</span>
        <span><i style={{ background: '#f59e0b' }} /> Assigned Riders ({riders.filter((r) => r.status === 'assigned').length})</span>
        {isRaining && (
          <span style={{ color: isStorm ? '#fda4af' : '#67e8f9', fontWeight: 700 }}>
            · {climate.mode.replace('_', ' ').toUpperCase()} ({climate.rainfall_mm}mm/hr)
          </span>
        )}
      </div>
      <div style={{ fontSize: 13, color: '#6c80a6', marginTop: 5 }}>
        Click any pulsing pin to inspect live store coverage or rider telemetry · Illustrative MMR coordinate plot.
      </div>
    </div>
  );
}
