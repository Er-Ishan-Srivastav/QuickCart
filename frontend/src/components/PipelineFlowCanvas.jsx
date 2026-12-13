/* QC_FONT_SCALE_V1 */
import React from 'react';

export function PipelineFlowCanvas({ telemetry, metrics, forecast, aggregation, climate, onNavigate }) {
  const beacon = telemetry?.beacon || {};
  const bm = beacon.metrics || {};
  const isStorm = climate?.mode === 'severe_storm';
  const eps = Number(bm.kafka_eps || metrics?.events_per_second_10s_avg || 0);
  const beaconOk = beacon.status === 'connected';

  const nodes = [
    {
      id: 'ingress',
      x: 24,
      y: 44,
      w: 155,
      h: 92,
      title: '1. INGRESS & CLIMATE',
      value: isStorm ? 'SAFETY HALT' : `${eps} eps`,
      sub: isStorm ? `${climate.rainfall_mm}mm Storm Gate` : `Orders: ${metrics?.orders_accepted ?? 0}`,
      accent: isStorm ? '#f43f5e' : '#06b6d4',
      tab: 'studio',
    },
    {
      id: 'redis',
      x: 215,
      y: 44,
      w: 155,
      h: 92,
      title: '2. REDIS ATOMIC LUA',
      value: `${Number(bm.hot_writes_ps || 0).toFixed(0)} cmd/s`,
      sub: `Outbox: ${telemetry?.outbox_pending ?? 0} pending`,
      accent: '#818cf8',
      tab: 'inventory',
    },
    {
      id: 'kafka',
      x: 406,
      y: 44,
      w: 162,
      h: 92,
      title: '3. KAFKA 3-BROKER',
      value: `${Number(bm.produced_total || 0).toLocaleString('en-IN')} msgs`,
      sub: `${bm.partitions || 12} parts · Lag ${bm.lag ?? 0}`,
      accent: '#10b981',
      tab: 'telemetry',
    },
    {
      id: 'spark',
      x: 604,
      y: 44,
      w: 162,
      h: 92,
      title: '4. PYSPARK & AI ETA',
      value: `${Number(metrics?.ai_scoring_p95_ms || 0)} ms p95`,
      sub: `${aggregation?.status === 'running' ? 'Spark Live' : 'Spark Wait'} · ${forecast?.forecast_rows || 0} SKUs`,
      accent: '#f59e0b',
      tab: 'telemetry',
    },
    {
      id: 'saarthi',
      x: 802,
      y: 44,
      w: 158,
      h: 92,
      title: '5. SAARTHI & WS PUSH',
      value: beaconOk ? `LIVE #${beacon.push_count}` : (Number(telemetry?.ws_clients || telemetry?.beacon?.metrics?.ws_clients || 0) > 0 ? 'WS LIVE' : 'STANDBY'),
      sub: `${metrics?.ws_clients ?? 0} WS · ${metrics?.event_to_websocket_p95_ms ?? 0}ms p95`,
      accent: beaconOk ? '#10b981' : '#f43f5e',
      tab: 'telemetry',
    },
  ];

  const links = [
    [179, 215, isStorm ? '#f43f5e' : '#06b6d4'],
    [370, 406, '#818cf8'],
    [568, 604, '#10b981'],
    [766, 802, '#f59e0b'],
  ];

  return (
    <div className="card" style={{ padding: '16px 18px' }}>
      <div className="card-head" style={{ marginBottom: 10 }}>
        <div>
          <div className="card-eyebrow">INTERACTIVE LIVE ARCHITECTURE TOPOLOGY</div>
          <h2 className="card-title">End-to-End Streaming Data Plane (Click Any Stage to Drill Down)</h2>
        </div>
        <span className={`tag ${isStorm ? 'err' : 'ok'}`}>
          {isStorm ? 'DISRUPTIVE CLIMATE GATE ACTIVE' : 'ALL PIPELINE STAGES NOMINAL'}
        </span>
      </div>

      <div className="chart-box" style={{ padding: 10 }}>
        <svg viewBox="0 0 984 180" role="img" aria-label="Animated QuickCart real-time architecture canvas">
          <defs>
            <pattern id="pipeGrid" width="24" height="24" patternUnits="userSpaceOnUse">
              <path d="M 24 0 L 0 0 0 24" fill="none" stroke="rgba(99,132,209,0.09)" strokeWidth="1" />
            </pattern>
            <filter id="softGlow" x="-20%" y="-20%" width="140%" height="140%">
              <feGaussianBlur stdDeviation="3.5" result="blur" />
              <feMerge>
                <feMergeNode in="blur" />
                <feMergeNode in="SourceGraphic" />
              </feMerge>
            </filter>
          </defs>

          <rect width="984" height="180" rx="10" fill="#070d1c" />
          <rect width="984" height="180" rx="10" fill="url(#pipeGrid)" />

          {/* Animated connector links */}
          {links.map(([x1, x2, color], i) => (
            <g key={i}>
              <line x1={x1} y1={90} x2={x2} y2={90} stroke="rgba(99,132,209,0.22)" strokeWidth="4" />
              <line x1={x1} y1={90} x2={x2} y2={90} stroke={color} strokeWidth="2.4" className="flow-line" filter="url(#softGlow)" />
              <circle r="3.5" fill={color} filter="url(#softGlow)">
                <animateMotion dur={`${1.1 + i * 0.15}s`} repeatCount="indefinite" path={`M ${x1} 90 L ${x2} 90`} />
              </circle>
            </g>
          ))}

          {/* Interactive stage cards */}
          {nodes.map((n) => (
            <g
              key={n.id}
              style={{ cursor: 'pointer' }}
              onClick={() => onNavigate?.(n.tab)}
            >
              <rect
                x={n.x}
                y={n.y}
                width={n.w}
                height={n.h}
                rx="12"
                fill="rgba(16, 25, 48, 0.94)"
                stroke={n.accent}
                strokeOpacity="0.6"
                strokeWidth="1.4"
              />
              <rect x={n.x + 12} y={n.y} width={n.w - 24} height="2.5" rx="2" fill={n.accent} />
              <circle cx={n.x + n.w - 14} cy={n.y + 18} r="4" fill={n.accent} filter="url(#softGlow)" />
              <text x={n.x + 12} y={n.y + 22} fill="#8ea4cf" fontSize="9.2" fontWeight="700" fontFamily="Inter, sans-serif">
                {n.title}
              </text>
              <text x={n.x + 12} y={n.y + 52} fill="#f3f6ff" fontSize="15.5" fontWeight="800" fontFamily="Plus Jakarta Sans, sans-serif">
                {n.value}
              </text>
              <text x={n.x + 12} y={n.y + 74} fill="#7e94bc" fontSize="10" fontFamily="JetBrains Mono, monospace">
                {n.sub}
              </text>
            </g>
          ))}

          {/* Footer legend bar */}
          <text x="26" y="162" fill="#6479a2" fontSize="10" fontFamily="JetBrains Mono, monospace">
            REJECTED (INVENTORY): {metrics?.orders_rejected_inventory ?? 0}   ·   REJECTED (CLIMATE): {metrics?.orders_rejected_climate ?? 0}   ·   DELIVERED: {metrics?.orders_delivered ?? 0}   ·   CANCELLED: {metrics?.orders_cancelled ?? 0}
          </text>
        </svg>
      </div>
    </div>
  );
}
