/* QC_FONT_SCALE_V1 */
import React from 'react';
import {
  CheckCircle2,
  CloudLightning,
  CloudRain,
  Flame,
  PackagePlus,
  Play,
  RefreshCw,
  RotateCcw,
  ShieldAlert,
  Sparkles,
  Sun,
  Truck,
  XCircle,
} from 'lucide-react';

const SINGLE_SCENARIOS = [
  {
    id: 'happy_path',
    title: '6-Stage Fulfillment',
    subtitle: 'Place → Pick → Pack → Rider → Deliver',
    icon: Truck,
    bg: 'rgba(16,185,129,0.16)',
    color: '#6ee7b7',
  },
  {
    id: 'low_inventory_rejection',
    title: 'Low-Stock Rejection',
    subtitle: 'Burst qty > stock → Lua HTTP 409',
    icon: ShieldAlert,
    bg: 'rgba(245,158,11,0.16)',
    color: '#fcd34d',
  },
  {
    id: 'disruptive_climate_rejection',
    title: 'Climate Disruption',
    subtitle: '68mm Red Alert halt + 24mm ETA surge',
    icon: CloudLightning,
    bg: 'rgba(244,63,94,0.16)',
    color: '#fda4af',
  },
  {
    id: 'midflight_cancel_release',
    title: 'Cancel & Release',
    subtitle: 'Mid-flight cancel → release reserved SKU',
    icon: RotateCcw,
    bg: 'rgba(6,182,212,0.16)',
    color: '#67e8f9',
  },
  {
    id: 'low_stock_restock_recovery',
    title: 'Restock Recovery',
    subtitle: '+25 inventory_event via Kafka outbox',
    icon: PackagePlus,
    bg: 'rgba(99,102,241,0.18)',
    color: '#c7d2fe',
  },
];

const WEATHERS = [
  { mode: 'clear', label: 'Clear Skies', meta: '0 mm/hr · 10m SLA', icon: Sun, storm: false },
  { mode: 'monsoon_rain', label: 'Heavy Monsoon', meta: '24 mm/hr · Dynamic ETA Surge', icon: CloudRain, storm: false },
  { mode: 'severe_storm', label: 'Red Alert Storm', meta: '68 mm/hr · Reject New Orders', icon: CloudLightning, storm: true },
  { mode: 'heatwave', label: 'Heatwave 43°C', meta: '0 mm/hr · Cold-Chain Priority', icon: Flame, storm: false },
];

export function ScenarioStudio({
  scenarioState,
  climate,
  rejections,
  onRunScenario,
  onSetClimate,
}) {
  const running = Boolean(scenarioState?.running);
  const steps = scenarioState?.steps || [];

  return (
    <div className="view-enter">
      {/* Hero Launch Bar */}
      <div className="hero-banner">
        <div>
          <div className="card-eyebrow">END-TO-END WORKFLOW CHOREOGRAPHY ENGINE</div>
          <div className="hero-title">Simulate Every Real-World Quick-Commerce Path in Sequence</div>
          <div className="card-desc" style={{ maxWidth: 680 }}>
            Runs live against Redis Atomic Lua, Kafka KRaft, PySpark 5m windows, ETA ML, and WebSocket push — including automatic rejections for stockouts and disruptive Mumbai monsoon storms.
          </div>
        </div>
        <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap' }}>
          <button
            className="icon-btn emerald"
            style={{ padding: '12px 18px', fontSize: 15.5 }}
            disabled={running}
            onClick={() => onRunScenario('rain_7pm_demo_story')}
          >
            <CloudRain size={16} />
            7 PM Heavy Rain Demo Story
          </button>
          <button
            className="icon-btn primary"
            style={{ padding: '12px 20px', fontSize: 15.5 }}
            disabled={running}
            onClick={() => onRunScenario('full_sequence')}
          >
            {running ? <RefreshCw size={16} className="spin" /> : <Play size={16} />}
            {running ? 'Choreography Running…' : 'Run Full 5-Workflow Sequence'}
          </button>
        </div>
      </div>

      {/* Individual Workflow Trigger Cards */}
      <div className="scenario-grid">
        {SINGLE_SCENARIOS.map((sc) => {
          const Icon = sc.icon;
          return (
            <button
              key={sc.id}
              className="scenario-card"
              disabled={running}
              onClick={() => onRunScenario(sc.id)}
            >
              <div className="scenario-icon" style={{ background: sc.bg, color: sc.color }}>
                <Icon size={18} />
              </div>
              <div>
                <div style={{ fontWeight: 700, fontSize: 15.5 }}>{sc.title}</div>
                <div style={{ fontSize: 13.5, color: '#8ea4cf', marginTop: 3 }}>{sc.subtitle}</div>
              </div>
              <div style={{ fontSize: 13, fontWeight: 700, color: sc.color, display: 'flex', alignItems: 'center', gap: 5 }}>
                <Sparkles size={12} /> Trigger live →
              </div>
            </button>
          );
        })}
      </div>

      <div className="grid-12">
        {/* Live Execution Timeline */}
        <div className="card">
          <div className="card-head">
            <div>
              <div className="card-eyebrow">LIVE SEQUENTIAL EXECUTION TIMELINE</div>
              <h2 className="card-title">
                {scenarioState?.run_id ? `Run ${scenarioState.run_id}` : 'Ready for Simulation'}
              </h2>
              <p className="card-desc">{scenarioState?.summary || 'Click "Run Full 5-Workflow Sequence" above to watch all 5 real workflows execute step-by-step.'}</p>
            </div>
            <span className={`tag ${running ? 'info' : steps.length ? 'ok' : 'neutral'}`}>
              {running ? 'EXECUTING LIVE' : steps.length ? 'LAST RUN COMPLETE' : 'IDLE'}
            </span>
          </div>

          {steps.length ? (
            <div className="timeline">
              {steps.map((st, idx) => (
                <div key={st.id} className={`timeline-step ${st.status}`}>
                  <div className="step-orb">
                    {st.status === 'running' ? (
                      <RefreshCw size={15} className="spin" />
                    ) : st.status === 'passed' ? (
                      <CheckCircle2 size={16} />
                    ) : st.status === 'rejected_expected' ? (
                      <ShieldAlert size={16} />
                    ) : st.status === 'error' ? (
                      <XCircle size={16} />
                    ) : (
                      <span className="mono">{idx + 1}</span>
                    )}
                  </div>
                  <div>
                    <div style={{ fontWeight: 700, fontSize: 15.5 }}>{st.title}</div>
                    <div style={{ fontSize: 14, color: '#b8c8e6', marginTop: 3 }}>{st.detail}</div>
                  </div>
                  <span
                    className={`tag ${
                      st.status === 'passed'
                        ? 'ok'
                        : st.status === 'rejected_expected'
                        ? 'warn'
                        : st.status === 'running'
                        ? 'info'
                        : st.status === 'error'
                        ? 'err'
                        : 'neutral'
                    }`}
                  >
                    {st.status === 'rejected_expected' ? 'GUARD VERIFIED' : st.status.toUpperCase()}
                  </span>
                </div>
              ))}
            </div>
          ) : (
            <div className="empty-state">
              Launch the <b>Full 5-Workflow Sequence</b> to watch:
              <br />
              1) Full 6-stage delivery · 2) Atomic stockout rejection · 3) Red-Alert climate halt & Monsoon ETA surge · 4) Mid-flight cancel & stock release · 5) Kafka restock recovery.
            </div>
          )}
        </div>

        {/* Live Mumbai Weather & Climate Chaos Controller */}
        <div className="card">
          <div className="card-head">
            <div>
              <div className="card-eyebrow">LIVE ENVIRONMENT & CHAOS CONTROL</div>
              <h2 className="card-title">Mumbai Climate Disruption Gate</h2>
              <p className="card-desc">Directly controls <span className="mono">OrderService</span> rainfall ETA surge & severe-storm rider safety halts.</p>
            </div>
            <span className={`tag ${climate?.mode === 'severe_storm' ? 'err' : climate?.mode === 'monsoon_rain' ? 'info' : 'ok'}`}>
              {(climate?.mode || 'clear').replace('_', ' ').toUpperCase()}
            </span>
          </div>

          <div className="weather-grid" style={{ gridTemplateColumns: 'repeat(2, minmax(0, 1fr))', marginBottom: 14 }}>
            {WEATHERS.map((w) => {
              const Icon = w.icon;
              const isActive = (climate?.mode || 'clear') === w.mode;
              return (
                <button
                  key={w.mode}
                  className={`weather-card ${isActive ? 'active' : ''} ${w.storm ? 'storm' : ''}`}
                  onClick={() => onSetClimate(w.mode)}
                >
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 6 }}>
                    <Icon size={18} color={w.storm ? '#fb7185' : isActive ? '#38bdf8' : '#a9b9d9'} />
                    {isActive && <span className={`tag ${w.storm ? 'err' : 'info'}`}>ACTIVE</span>}
                  </div>
                  <div style={{ fontWeight: 700, fontSize: 15 }}>{w.label}</div>
                  <div style={{ fontSize: 13, color: '#8ea4cf', marginTop: 2 }}>{w.meta}</div>
                </button>
              );
            })}
          </div>

          <div className={`notice-box ${climate?.mode === 'clear' ? 'ok' : ''}`}>
            <b>Live Advisory:</b> {climate?.advisory || 'Clear MMR skies · Standard 10-min SLA active'}
            <div className="mono" style={{ marginTop: 6, fontSize: 13 }}>
              Rainfall: {climate?.rainfall_mm ?? 0} mm/hr · Wind: {climate?.wind_kmph ?? 8} km/h · Auto-Reject ≥ 45mm: ON
            </div>
          </div>
        </div>
      </div>

      {/* Persistent Rejection Ledger */}
      <div className="card">
        <div className="card-head">
          <div>
            <div className="card-eyebrow">GUARDRAIL AUDIT LOG (KAFKA ALERTS + REDIS)</div>
            <h2 className="card-title">Order Rejection Ledger — Low Inventory & Disruptive Climate ({rejections.length})</h2>
          </div>
        </div>
        <div className="table-wrap">
          <table className="saas-table">
            <thead>
              <tr>
                <th>Time</th>
                <th>Order ID</th>
                <th>Rejection Cause</th>
                <th>Details</th>
              </tr>
            </thead>
            <tbody>
              {rejections.length ? (
                rejections.slice(0, 20).map((r, i) => (
                  <tr key={`${r.order_id}-${i}`}>
                    <td className="mono" style={{ color: '#8ea4cf' }}>
                      {r.timestamp ? new Date(r.timestamp).toLocaleTimeString('en-IN') : '—'}
                    </td>
                    <td className="mono"><b>{r.order_id}</b></td>
                    <td>
                      <span className={`tag ${r.category === 'disruptive_climate' ? 'err' : 'warn'}`}>
                        {r.category === 'disruptive_climate' ? 'DISRUPTIVE CLIMATE' : 'LOW INVENTORY'}
                      </span>
                    </td>
                    <td style={{ color: '#c4d2ec', maxWidth: 520 }}>{r.reason}</td>
                  </tr>
                ))
              ) : (
                <tr>
                  <td colSpan="4" className="empty-state">
                    No rejections logged yet. Trigger <b>Low-Stock Rejection</b> or <b>Climate Disruption</b> above to test live guardrails.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
