import React from 'react';

export function LiveAreaChart({ data, valueKey, color = '#6366f1', unit = '', height = 130 }) {
  const safe = data.length ? data : [{ t: '', [valueKey]: 0 }];
  const vals = safe.map((d) => Number(d[valueKey] || 0));
  const maxVal = Math.max(1, ...vals);
  const w = 480;
  const h = height;
  const padX = 8;
  const padY = 14;
  const step = safe.length > 1 ? (w - padX * 2) / (safe.length - 1) : 0;

  const pts = vals.map((v, i) => {
    const x = padX + i * step;
    const y = h - padY - (v / maxVal) * (h - padY * 2);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });

  const linePath = `M ${pts.join(' L ')}`;
  const areaPath = `${linePath} L ${(padX + (safe.length - 1) * step).toFixed(1)},${h - padY} L ${padX},${h - padY} Z`;
  const latest = vals[vals.length - 1] ?? 0;
  const peak = Math.max(...vals);
  const gradId = `grad-${valueKey}-${color.replace('#', '')}`;

  return (
    <div className="chart-box">
      <div style={{ display: 'flex', justifyContent: 'space-between', marginBottom: 8, fontSize: 12 }}>
        <span style={{ color: '#a5b4cf' }}>
          Current: <b style={{ color: '#f1f5ff', fontFamily: 'JetBrains Mono' }}>{latest}{unit}</b>
        </span>
        <span style={{ color: '#6c7f9e' }}>
          Peak ({safe.length} samples): <b style={{ color: '#a5b4cf', fontFamily: 'JetBrains Mono' }}>{peak}{unit}</b>
        </span>
      </div>
      <svg viewBox={`0 0 ${w} ${h}`} role="img" aria-label={`Live ${valueKey} trend`}>
        <defs>
          <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor={color} stopOpacity="0.38" />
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
            stroke="#1e2c48"
            strokeDasharray="3 4"
            strokeWidth="1"
          />
        ))}
        {safe.length > 1 && <path d={areaPath} fill={`url(#${gradId})`} />}
        <path d={linePath} fill="none" stroke={color} strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" />
        {vals.length > 0 && (
          <circle
            cx={padX + (vals.length - 1) * step}
            cy={h - padY - (latest / maxVal) * (h - padY * 2)}
            r="4"
            fill={color}
            stroke="#070b14"
            strokeWidth="2"
          />
        )}
      </svg>
    </div>
  );
}

export function FleetMap({ stores, riders }) {
  const pts = [
    ...stores.map((x) => ({
      id: x.store_id,
      name: x.store_name || x.store_id,
      lat: Number(x.latitude),
      lon: Number(x.longitude),
      type: 'store',
    })),
    ...riders.map((x) => ({
      id: x.rider_id,
      name: `${x.rider_id} (${x.status || 'available'})`,
      lat: Number(x.lat),
      lon: Number(x.lon),
      type: x.status === 'assigned' ? 'assigned' : 'rider',
    })),
  ].filter((p) => Number.isFinite(p.lat) && Number.isFinite(p.lon));

  if (!pts.length) {
    return <div className="empty-state">Waiting for dark-store and rider location coordinates.</div>;
  }

  const minLat = Math.min(...pts.map((x) => x.lat)) - 0.012;
  const maxLat = Math.max(...pts.map((x) => x.lat)) + 0.012;
  const minLon = Math.min(...pts.map((x) => x.lon)) - 0.012;
  const maxLon = Math.max(...pts.map((x) => x.lon)) + 0.012;

  const xy = (p) => ({
    x: 20 + ((p.lon - minLon) / (maxLon - minLon || 1)) * 520,
    y: 18 + ((maxLat - p.lat) / (maxLat - minLat || 1)) * 224,
  });

  return (
    <div className="chart-box">
      <svg viewBox="0 0 560 260" role="img" aria-label="Illustrative MMR dark-store and rider coordinate plot">
        <defs>
          <pattern id="saasGrid" width="28" height="28" patternUnits="userSpaceOnUse">
            <path d="M 28 0 L 0 0 0 28" fill="none" stroke="#182640" strokeWidth="0.8" />
          </pattern>
        </defs>
        <rect width="560" height="260" rx="8" fill="#09101f" />
        <rect width="560" height="260" rx="8" fill="url(#saasGrid)" />
        {pts.map((p) => {
          const q = xy(p);
          const fill = p.type === 'store' ? '#818cf8' : p.type === 'assigned' ? '#f59e0b' : '#10b981';
          return (
            <g key={`${p.type}-${p.id}`}>
              {p.type === 'store' && <circle cx={q.x} cy={q.y} r="10" fill="rgba(129,140,248,0.14)" />}
              <circle cx={q.x} cy={q.y} r={p.type === 'store' ? 5.2 : 3.6} fill={fill} stroke="#070b14" strokeWidth="1.5" />
              <title>{`${p.name} · (${p.lat.toFixed(4)}, ${p.lon.toFixed(4)})`}</title>
            </g>
          );
        })}
      </svg>
      <div className="map-legend">
        <span><i style={{ background: '#818cf8' }} /> Dark Stores ({stores.length})</span>
        <span><i style={{ background: '#10b981' }} /> Available Riders ({riders.filter((r) => r.status !== 'assigned').length})</span>
        <span><i style={{ background: '#f59e0b' }} /> Assigned Riders ({riders.filter((r) => r.status === 'assigned').length})</span>
      </div>
      <div style={{ fontSize: 11, color: '#6c7f9e', marginTop: 6 }}>
        Illustrative MMR geospatial coordinate plot — not road-network turn-by-turn routing.
      </div>
    </div>
  );
}
