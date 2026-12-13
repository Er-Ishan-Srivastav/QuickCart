/* QC_FONT_SCALE_V1 */
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import FleetRadarMap from './components/FleetRadarMap';
import { QuickCartLogoMark, QuickCartHeroBanner } from './components/QuickCartBrand';
import {
  Activity,
  AlertTriangle,
  Box,
  CheckCircle2,
  CloudLightning,
  CloudRain,
  Cpu,
  Layers,
  LayoutDashboard,
  MapPin,
  PackagePlus,
  Play,
  Radio,
  RefreshCw,
  ShoppingBag,
  ShoppingCart,
  Sliders,
  Sparkles,
  Sun,
  Truck,
  Workflow,
  X,
  Zap,
} from 'lucide-react';
import { PipelineFlowCanvas } from './components/PipelineFlowCanvas.jsx';
import { RestockInspectorDrawer, StockAdjustModal } from './components/RestockDrawer.jsx';
import { ScenarioStudio } from './components/ScenarioStudio.jsx';
import { FleetMap, LiveAreaChart, OutcomeDonutChart } from './components/SparkCharts.jsx';

const API = (import.meta.env.VITE_API_BASE || import.meta.env.VITE_API_URL || 'http://localhost:8000').replace(/\/$/, '');
const money = (n) =>
  new Intl.NumberFormat('en-IN', { style: 'currency', currency: 'INR', maximumFractionDigits: 0 }).format(Number(n || 0));

const STAGES = ['accepted', 'picking', 'packed', 'rider_assigned', 'picked_up', 'delivered'];
const NEXT_STATUS = {
  accepted: 'picking',
  picking: 'packed',
  packed: 'rider_assigned',
  rider_assigned: 'picked_up',
  picked_up: 'delivered',
};
const CANCELLABLE = new Set(['accepted', 'picking', 'packed', 'rider_assigned']);

const DELIVERY_PRESETS = [
  { label: 'Bandra Kurla (MMR)', lat: '19.0653', lon: '72.8687' },
  { label: 'Kharghar Sector 12', lat: '19.0473', lon: '73.0699' },
  { label: 'Andheri West', lat: '19.1363', lon: '72.8277' },
  { label: 'Powai Lake', lat: '19.1197', lon: '72.9051' },
];

const NAV_ITEMS = [
  { id: 'overview', label: 'Executive Ops', icon: LayoutDashboard },
  { id: 'studio', label: 'Workflow & Chaos Studio', icon: Workflow },
  { id: 'orders', label: 'Orders & Fleet Radar', icon: Truck },
  { id: 'inventory', label: 'Inventory & Restock', icon: Box },
  { id: 'telemetry', label: 'Streaming, ML & Saarthi', icon: Cpu },
  { id: 'storefront', label: 'Customer Storefront', icon: ShoppingBag },
];

function AnimatedNumber({ value, decimals = 0, suffix = '' }) {
  const num = Number(value || 0);
  const [display, setDisplay] = useState(num);
  const prevRef = useRef(num);

  useEffect(() => {
    const start = prevRef.current;
    const diff = num - start;
    if (Math.abs(diff) < 0.001) {
      setDisplay(num);
      return;
    }
    const duration = 420;
    const t0 = performance.now();
    let raf;
    const step = (now) => {
      const p = Math.min(1, (now - t0) / duration);
      const eased = 1 - Math.pow(1 - p, 3);
      setDisplay(start + diff * eased);
      if (p < 1) raf = requestAnimationFrame(step);
      else prevRef.current = num;
    };
    raf = requestAnimationFrame(step);
    return () => cancelAnimationFrame(raf);
  }, [num]);

  const formatted =
    decimals > 0
      ? display.toFixed(decimals)
      : Math.round(display).toLocaleString('en-IN');
  return <>{formatted}{suffix}</>;
}

function slaLabel(promisedBy, now) {
  const deadline = new Date(promisedBy || '').getTime();
  if (!Number.isFinite(deadline)) return { text: 'SLA N/A', overdue: false };
  const remaining = deadline - now;
  const minutes = Math.floor(Math.abs(remaining) / 60000);
  const seconds = String(Math.floor((Math.abs(remaining) % 60000) / 1000)).padStart(2, '0');
  return remaining < 0
    ? { text: `OVERDUE ${minutes}:${seconds}`, overdue: true }
    : { text: `${minutes}:${seconds} left`, overdue: false };
}

function statusTagClass(status) {
  if (status === 'delivered') return 'ok';
  if (status === 'cancelled') return 'err';
  if (status === 'rider_assigned' || status === 'picked_up') return 'info';
  return 'warn';
}

const QC_CAT_EMOJI = (cat = '') => {
  const c = String(cat).toLowerCase();
  if (c.includes('fruit') || c.includes('veg')) return '🥬';
  if (c.includes('dairy') || c.includes('bakery')) return '🥛';
  if (c.includes('staple') || c.includes('rice') || c.includes('oil')) return '🌾';
  if (c.includes('snack') || c.includes('bev') || c.includes('tea')) return '☕';
  if (c.includes('meat') || c.includes('sea')) return '🐟';
  if (c.includes('frozen')) return '🧊';
  if (c.includes('baby') || c.includes('pet')) return '🍼';
  if (c.includes('health') || c.includes('personal')) return '🧴';
  if (c.includes('house')) return '🧼';
  return '🛒';
};

export default function App() {
  const [tab, setTab] = useState('overview');
  const [stores, setStores] = useState([]);
  const [products, setProducts] = useState([]);
  const [overview, setOverview] = useState({});
  const [orders, setOrders] = useState([]);
  const [metrics, setMetrics] = useState({});
  const [riders, setRiders] = useState([]);
  const [restock, setRestock] = useState([]);
  const [streaming, setStreaming] = useState({ stores: [] });
  const [forecastHealth, setForecastHealth] = useState({});
  const [telemetry, setTelemetry] = useState({ beacon: {}, kafka_topics: {} });
  const [climate, setClimate] = useState({ mode: 'clear', rainfall_mm: 0, wind_kmph: 8, advisory: 'Clear MMR skies' });
  const [rejections, setRejections] = useState([]);
  const [scenarioState, setScenarioState] = useState({ running: false, steps: [] });
  const [events, setEvents] = useState([]);
  const [history, setHistory] = useState([]);

  const [wsConnected, setWsConnected] = useState(false);
  const [lastSyncedAt, setLastSyncedAt] = useState(null);
  const [clock, setClock] = useState(Date.now());
  const [toast, setToast] = useState(null);
  const [busyOrderId, setBusyOrderId] = useState(null);

  const [orderSearch, setOrderSearch] = useState('');
  const [orderStatusFilter, setOrderStatusFilter] = useState('all');
  const [storeFilter, setStoreFilter] = useState('all');
  const [restockSourceFilter, setRestockSourceFilter] = useState('all');
  const [restockSearch, setRestockSearch] = useState('');
  const [inspectItem, setInspectItem] = useState(null);
  const [adjustModal, setAdjustModal] = useState(null);

  const [skuQuery, setSkuQuery] = useState('');
  const [categoryFilter, setCategoryFilter] = useState('All');
  const [cart, setCart] = useState({});
  const [lat, setLat] = useState('19.0760');
  const [lon, setLon] = useState('72.8777');
  const [placingOrder, setPlacingOrder] = useState(false);
  const [lastCustomerOrder, setLastCustomerOrder] = useState(null);
  const [fbtData, setFbtData] = useState({ recommendations: [], model_summary: {}, mode: 'popular_basket_starters' });

  const showToast = useCallback((text, isError = false) => {
    setToast({ text, isError, id: Date.now() });
  }, []);

  const loadProducts = useCallback(async () => {
    try {
      const res = await fetch(`${API}/api/v1/products?limit=2000&include_availability=true`);
      if (res.ok) setProducts(await res.json());
    } catch {}
  }, []);

  const reload = useCallback(async () => {
    try {
      const [s, o, m, rr, rs, st, fh, tel, cl, rej, sc] = await Promise.all([
        fetch(`${API}/api/v1/stores`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/overview`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/metrics`).then((x) => x.json()),
        fetch(`${API}/api/v1/riders`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/restock?limit=100`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/streaming`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/forecast-health`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/telemetry`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/climate`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/rejections?limit=40`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/scenarios/state`).then((x) => x.json()),
      ]);
      setStores(Array.isArray(s) ? s : []);
      setOverview(o || {});
      setOrders(o?.orders || []);
      setMetrics(m || {});
      setRiders(Array.isArray(rr) ? rr : []);
      setRestock(Array.isArray(rs) ? rs : []);
      setStreaming(st || { stores: [] });
      setForecastHealth(fh || {});
      setTelemetry(tel || { beacon: {}, kafka_topics: {} });
      if (cl?.mode) setClimate(cl);
      setRejections(Array.isArray(rej) ? rej : []);
      if (sc) setScenarioState(sc);
      setLastSyncedAt(Date.now());

      const bm = tel?.beacon?.metrics || {};
      setHistory((prev) => [
        ...prev.slice(-23),
        {
          t: new Date().toLocaleTimeString('en-IN', { hour12: false }),
          eps: Number(bm.kafka_eps || m?.events_per_second_10s_avg || 0),
          e2e: Number(m?.event_to_websocket_p95_ms || bm.e2e_p95_ms || 0),
          ai: Number(m?.ai_scoring_p95_ms || bm.ai_p95_ms || 0),
        },
      ]);
    } catch {
      showToast('Connecting to QuickCart backend… (Render free-tier containers wake in ~30–60s on first visit; local Docker uses port 8000).', true);
    }
  }, [showToast]);

  useEffect(() => {
    reload();
    loadProducts();
    const poll = setInterval(reload, 4000);
    const prodPoll = setInterval(loadProducts, 30000);
    const tick = setInterval(() => setClock(Date.now()), 1000);

    let ws;
    let closed = false;
    const connectWs = () => {
      try {
        ws = new WebSocket(`${API.replace(/^http/, 'ws')}/ws/v1/quickcart`);
        ws.onopen = () => setWsConnected(true);
        ws.onclose = () => {
          setWsConnected(false);
          if (!closed) setTimeout(connectWs, 3000);
        };
        ws.onmessage = (e) => {
          try {
            const evt = JSON.parse(e.data);
            setEvents((old) => [{ ...evt, _rx: Date.now() }, ...old].slice(0, 35));
            if (evt.type === 'scenario.updated' && evt.data) {
              setScenarioState(evt.data);
              if (evt.data.climate) setClimate(evt.data.climate);
            }
            if (evt.type === 'weather.updated' && evt.data) {
              setClimate(evt.data);
            }
            if (evt.type === 'order.rejected' && evt.data) {
              setRejections((old) => [evt.data, ...old].slice(0, 40));
            }
            if (evt.type === 'order.created' || evt.type === 'order.updated') {
              const order = evt.data;
              if (order?.order_id) {
                setOrders((old) => {
                  const next = [order, ...old.filter((x) => x.order_id !== order.order_id)];
                  return ['delivered', 'cancelled'].includes(order.status)
                    ? next.filter((x) => x.order_id !== order.order_id)
                    : next.slice(0, 120);
                });
                setLastCustomerOrder((curr) => (curr?.order_id === order.order_id ? order : curr));
              }
            }
          } catch {}
        };
      } catch {}
    };
    connectWs();

    return () => {
      closed = true;
      clearInterval(poll);
      clearInterval(prodPoll);
      clearInterval(tick);
      ws?.close();
    };
  }, [reload, loadProducts]);

  const beacon = telemetry.beacon || {};
  const bm = beacon.metrics || {};
  const forecast = forecastHealth.forecast || {};
  const aggregation = forecastHealth.aggregation || {};

  const categories = useMemo(() => {
    const set = new Set(['All']);
    products.forEach((p) => p.category && set.add(p.category));
    return Array.from(set).slice(0, 14);
  }, [products]);

  const filteredProducts = useMemo(() => {
    const q = skuQuery.trim().toLowerCase();
    return products
      .filter((p) => {
        if (categoryFilter !== 'All' && p.category !== categoryFilter) return false;
        if (!q) return true;
        return (
          (p.product_name || '').toLowerCase().includes(q) ||
          (p.category || '').toLowerCase().includes(q) ||
          (p.sku_id || '').toLowerCase().includes(q)
        );
      })
      .slice(0, 36);
  }, [products, skuQuery, categoryFilter]);

  const filteredOrders = useMemo(() => {
    const q = orderSearch.trim().toLowerCase();
    return orders.filter((o) => {
      if (orderStatusFilter !== 'all' && o.status !== orderStatusFilter) return false;
      if (storeFilter !== 'all' && o.selected_store_id !== storeFilter) return false;
      if (!q) return true;
      return (
        (o.order_id || '').toLowerCase().includes(q) ||
        (o.selected_store_id || '').toLowerCase().includes(q) ||
        (o.assigned_rider_id || '').toLowerCase().includes(q)
      );
    });
  }, [orders, orderSearch, orderStatusFilter, storeFilter]);

  const filteredRestock = useMemo(() => {
    const q = restockSearch.trim().toLowerCase();
    return restock.filter((r) => {
      if (storeFilter !== 'all' && r.store_id !== storeFilter) return false;
      if (restockSourceFilter !== 'all' && r.forecast_source !== restockSourceFilter) return false;
      if (!q) return true;
      return (r.store_id || '').toLowerCase().includes(q) || (r.sku_id || '').toLowerCase().includes(q);
    });
  }, [restock, storeFilter, restockSourceFilter, restockSearch]);

  const cartItems = useMemo(
    () => Object.entries(cart).filter(([, qty]) => qty > 0).map(([sku_id, quantity]) => ({ sku_id, quantity })),
    [cart]
  );

  const cartKey = cartItems.map((x) => x.sku_id).sort().join(',');
  useEffect(() => {
    let active = true;
    fetch(`${API}/api/v1/recommendations/basket`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ sku_ids: cartItems.map((x) => x.sku_id), limit: 5 }),
    })
      .then((r) => (r.ok ? r.json() : null))
      .then((data) => {
        if (active && data) setFbtData(data);
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, [cartKey]);

  const cartTotal = useMemo(
    () =>
      cartItems.reduce(
        (sum, x) => sum + Number(products.find((p) => p.sku_id === x.sku_id)?.list_price_inr || 0) * x.quantity,
        0
      ),
    [cartItems, products]
  );

  const adjustCart = (sku, delta) => {
    setCart((prev) => {
      const next = Math.max(0, (prev[sku] || 0) + delta);
      const copy = { ...prev };
      if (next === 0) delete copy[sku];
      else copy[sku] = next;
      return copy;
    });
  };

  const runScenario = async (scenario) => {
    try {
      const res = await fetch(`${API}/api/v1/ops/scenarios/run`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ scenario }),
      });
      const body = await res.json();
      if (!res.ok) throw new Error(body.detail || 'Could not start workflow');
      setScenarioState(body);
      setTab('studio');
      showToast(`Started workflow choreography: ${scenario.replace(/_/g, ' ')}`);
    } catch (e) {
      showToast(e.message, true);
    }
  };

  const setClimateMode = async (mode) => {
    try {
      const res = await fetch(`${API}/api/v1/ops/climate`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ mode }),
      });
      const body = await res.json();
      if (!res.ok) throw new Error(body.detail || 'Climate update failed');
      setClimate(body);
      showToast(`Mumbai climate switched to ${mode.replace('_', ' ').toUpperCase()} (${body.rainfall_mm} mm/hr)`);
      reload();
    } catch (e) {
      showToast(e.message, true);
    }
  };

  const transitionOrder = async (order, nextStatus) => {
    if (!nextStatus) return;
    setBusyOrderId(order.order_id);
    try {
      const res = await fetch(`${API}/api/v1/orders/${order.order_id}/status`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ status: nextStatus }),
      });
      const body = await res.json();
      if (!res.ok) throw new Error(body.detail || 'Transition rejected');
      showToast(`${order.order_id} → ${nextStatus}${body.assigned_rider_id ? ` · Rider ${body.assigned_rider_id}` : ''}`);
      reload();
    } catch (e) {
      showToast(e.message, true);
    } finally {
      setBusyOrderId(null);
    }
  };

  const placeOrder = async () => {
    if (!cartItems.length) return;
    setPlacingOrder(true);
    try {
      const res = await fetch(`${API}/api/v1/orders`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          customer_lat: Number(lat),
          customer_lon: Number(lon),
          items: cartItems,
          cart_value: cartTotal,
        }),
      });
      const body = await res.json();
      if (!res.ok) throw new Error(body.detail || 'Order placement failed');
      setLastCustomerOrder(body);
      showToast(`Order ${body.order_id} accepted · Store ${body.selected_store_id} · ETA ${body.predicted_delivery_minutes} min`);
      setCart({});
      reload();
    } catch (e) {
      showToast(e.message, true);
    } finally {
      setPlacingOrder(false);
    }
  };

  const submitInventoryAdjustment = async (payload) => {
    const res = await fetch(`${API}/api/v1/ops/inventory/adjust`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const body = await res.json();
    if (!res.ok) {
      showToast(body.detail || 'Inventory adjustment failed', true);
      throw new Error(body.detail || 'Failed');
    }
    showToast(`Queued inventory_event (${body.quantity_delta > 0 ? '+' : ''}${body.quantity_delta} units) for ${body.store_id}/${body.sku_id}`);
    reload();
  };

  const beaconOk = beacon.status === 'connected';
  const syncedAgo = lastSyncedAt ? Math.max(0, Math.floor((clock - lastSyncedAt) / 1000)) : null;
  const isStorm = climate?.mode === 'severe_storm';
  const isRain = climate?.mode === 'monsoon_rain';

  return (
    <div className="saas-shell">
      <aside className="sidebar">
        <div className="brand">
          <QuickCartLogoMark size={42} />
          <div>
            <div className="brand-title">QuickCart Cloud</div>
            <div className="brand-sub">Team 5 · Autonomous Ops OS</div>
          </div>
        </div>

        <div className="env-card">
          <div className="env-card-top">
            <span>MMR Dark-Store Mesh</span>
            <span className="tag ok">{stores.length || 20} LIVE</span>
          </div>
          <div className="env-card-sub">Kafka KRaft · PySpark 3.5 · Redis Lua</div>
        </div>

        <div className="nav-section-label">Control Plane</div>
        <nav className="nav-list">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            let badge = null;
            if (item.id === 'studio' && scenarioState?.running) badge = 'LIVE';
            if (item.id === 'orders') badge = overview.active_orders ?? orders.length;
            if (item.id === 'inventory') badge = overview.low_stock_count ?? 0;
            if (item.id === 'storefront' && cartItems.length) badge = cartItems.length;
            return (
              <button
                key={item.id}
                className={`nav-btn ${tab === item.id ? 'active' : ''}`}
                onClick={() => setTab(item.id)}
              >
                <span className="nav-btn-left">
                  <Icon size={16} />
                  {item.label}
                </span>
                {badge !== null && <span className="nav-badge">{badge}</span>}
              </button>
            );
          })}
        </nav>

        <div style={{ marginTop: 18 }}>
          <button
            className="icon-btn emerald"
            style={{ width: '100%', justifyContent: 'center', padding: '10px 12px' }}
            disabled={scenarioState?.running}
            onClick={() => runScenario('full_sequence')}
          >
            {scenarioState?.running ? <RefreshCw size={14} className="spin" /> : <Play size={14} />}
            {scenarioState?.running ? 'Running Sequence…' : 'Run 5-Workflow Demo'}
          </button>
        </div>

        <div className="sidebar-footer">
          <div className="mini-stat"><span>Saarthi Beacon</span><b>{beaconOk ? `OK (#${beacon.push_count || 0})` : (beacon.status || 'init')}</b></div>
          <div className="mini-stat"><span>Kafka Messages</span><b>{Number(bm.produced_total || 0).toLocaleString('en-IN')}</b></div>
          <div className="mini-stat"><span>Rejections Caught</span><b>{metrics.orders_rejected_total ?? 0}</b></div>
          <div className="mini-stat"><span>Gold Lake Rows</span><b>{Number(bm.gold_rows || 0).toLocaleString('en-IN')}</b></div>
        </div>
      </aside>

      <div className="main-area">
        <header className="topbar">
          <div className="topbar-left">
            <h1>{NAV_ITEMS.find((n) => n.id === tab)?.label}</h1>
            <div className="topbar-sub">
              <span>{new Date(clock).toLocaleTimeString('en-IN', { hour12: true })} IST</span>
              <span>·</span>
              <span>{syncedAgo !== null ? `Synced ${syncedAgo}s ago` : 'Syncing…'}</span>
            </div>
          </div>

          <div className="topbar-right">
            <button
              className={`pill clickable ${isStorm ? 'storm' : isRain ? 'info' : 'ok'}`}
              onClick={() => setTab('studio')}
              title="Open Mumbai Climate & Workflow Studio"
            >
              {isStorm ? <CloudLightning size={13} /> : isRain ? <CloudRain size={13} /> : <Sun size={13} />}
              {(climate?.mode || 'clear').replace('_', ' ').toUpperCase()} ({climate?.rainfall_mm ?? 0}mm)
            </button>

            <button
              className={`pill clickable ${beaconOk ? 'ok' : 'err'}`}
              onClick={() => setTab('telemetry')}
              title={beacon.error || 'Saarthi live telemetry beacon'}
            >
              <Radio size={13} />
              {beaconOk ? `SAARTHI LIVE #${beacon.push_count}` : `BEACON: ${(beacon.status || 'INIT').toUpperCase()}`}
            </button>

            <span className={`pill ${wsConnected ? 'ok' : 'warn'}`}>
              <i className={`dot ${wsConnected ? 'pulse' : ''}`} />
              {wsConnected ? 'WS STREAM LIVE' : 'RECONNECTING'}
            </span>

            <button className="icon-btn" onClick={() => setAdjustModal({})}>
              <PackagePlus size={14} /> Stock Event
            </button>
          </div>
        </header>

        <main className="content">
          {/* Active Climate Banner */}
          {(isStorm || isRain) && (
            <div className={`climate-banner ${isRain ? 'rain' : ''}`}>
              <div style={{ display: 'flex', alignItems: 'center', gap: 11 }}>
                {isStorm ? <CloudLightning size={20} color="#fb7185" /> : <CloudRain size={20} color="#38bdf8" />}
                <div>
                  <b style={{ fontSize: 15.5 }}>
                    {isStorm ? 'DISRUPTIVE CLIMATE SAFETY HALT ACTIVE' : 'HEAVY MONSOON ETA SURGE ACTIVE'}
                  </b>
                  <div style={{ fontSize: 14, color: '#cbd5e1', marginTop: 2 }}>{climate.advisory}</div>
                </div>
              </div>
              <button className="icon-btn" onClick={() => setClimateMode('clear')}>Restore Clear Skies</button>
            </div>
          )}

          {toast && (
            <div className={`toast ${toast.isError ? 'error' : ''}`}>
              <span>{toast.text}</span>
              <button onClick={() => setToast(null)} aria-label="Dismiss"><X size={15} /></button>
            </div>
          )}

          {/* TAB 1: EXECUTIVE OPS */}
          {tab === 'overview' && (
            <div className="view-enter">
              <QuickCartHeroBanner />
              <div className="kpi-grid">
                <div className="kpi-card" style={{ '--accent': '#6366f1' }}>
                  <div className="kpi-top"><span>Active Orders</span><ShoppingCart size={14} /></div>
                  <div className="kpi-val"><AnimatedNumber value={overview.active_orders} /></div>
                  <div className="kpi-sub">{metrics.orders_accepted ?? 0} accepted · {metrics.orders_delivered ?? 0} delivered</div>
                </div>
                <div className="kpi-card" style={{ '--accent': '#06b6d4' }}>
                  <div className="kpi-top"><span>Live Throughput</span><Activity size={14} /></div>
                  <div className="kpi-val"><AnimatedNumber value={bm.kafka_eps || metrics.events_per_second_10s_avg} decimals={1} suffix=" /s" /></div>
                  <div className="kpi-sub">10s avg: {metrics.events_per_second_10s_avg ?? 0} eps</div>
                </div>
                <div className="kpi-card" style={{ '--accent': '#10b981' }}>
                  <div className="kpi-top"><span>Event → UI p95</span><Zap size={14} /></div>
                  <div className="kpi-val"><AnimatedNumber value={metrics.event_to_websocket_p95_ms} decimals={1} suffix=" ms" /></div>
                  <div className="kpi-sub">SLA Target: &lt; 3,000 ms</div>
                </div>
                <div className="kpi-card" style={{ '--accent': '#818cf8' }}>
                  <div className="kpi-top"><span>AI ETA p95</span><Cpu size={14} /></div>
                  <div className="kpi-val"><AnimatedNumber value={metrics.ai_scoring_p95_ms} decimals={2} suffix=" ms" /></div>
                  <div className="kpi-sub">Consumer lag: {bm.lag ?? metrics.consumer_lag ?? 0}</div>
                </div>
                <div className="kpi-card" style={{ '--accent': '#f43f5e' }}>
                  <div className="kpi-top"><span>Guardrail Rejects</span><AlertTriangle size={14} /></div>
                  <div className="kpi-val"><AnimatedNumber value={metrics.orders_rejected_total} /></div>
                  <div className="kpi-sub">{metrics.orders_rejected_inventory ?? 0} stock · {metrics.orders_rejected_climate ?? 0} climate</div>
                </div>
                <div className="kpi-card" style={{ '--accent': '#f59e0b' }}>
                  <div className="kpi-top"><span>Low-Stock SKUs</span><Layers size={14} /></div>
                  <div className="kpi-val"><AnimatedNumber value={overview.low_stock_count} /></div>
                  <div className="kpi-sub">{riders.length} live riders tracked</div>
                </div>
              </div>

              <PipelineFlowCanvas
                telemetry={telemetry}
                metrics={metrics}
                forecast={forecast}
                aggregation={aggregation}
                climate={climate}
                onNavigate={setTab}
              />

              <div className="grid-2">
                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">INTERACTIVE STREAM TELEMETRY</div>
                      <h2 className="card-title">Live Pipeline Throughput (Hover to Inspect)</h2>
                    </div>
                    <span className="tag info">Kafka + Redis</span>
                  </div>
                  <LiveAreaChart data={history} valueKey="eps" color="#6366f1" unit=" eps" />
                </div>

                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">END-TO-END LATENCY SLA</div>
                      <h2 className="card-title">Event → Browser WebSocket p95 (ms)</h2>
                    </div>
                    <span className="tag ok">SLA &lt; 3,000 ms</span>
                  </div>
                  <LiveAreaChart data={history} valueKey="e2e" color="#10b981" unit=" ms" />
                </div>
              </div>

              <div className="grid-3">
                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">WORKFLOW OUTCOME MIX</div>
                      <h2 className="card-title">Fulfillment vs Guardrail Blocks</h2>
                    </div>
                    <button className="icon-btn" style={{ padding: '5px 9px', fontSize: 13 }} onClick={() => setTab('studio')}>
                      Studio →
                    </button>
                  </div>
                  <OutcomeDonutChart metrics={metrics} />
                </div>

                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">DARK-STORE COVERAGE</div>
                      <h2 className="card-title">Lowest Stock Coverage</h2>
                    </div>
                    <button className="icon-btn" style={{ padding: '5px 9px', fontSize: 13 }} onClick={() => setTab('inventory')}>
                      All →
                    </button>
                  </div>
                  {(overview.inventory_health || []).slice(0, 6).map((x) => (
                    <div className="bar-row" key={x.store_id}>
                      <div>
                        <b className="mono">{x.store_id}</b>
                        <div style={{ fontSize: 12.5, color: '#6c80a6' }}>{x.low_stock_skus} low · {x.out_of_stock_skus} OOS</div>
                      </div>
                      <div className="bar-track">
                        <div className="bar-fill" style={{ width: `${Math.max(2, Math.min(100, x.stock_coverage_pct))}%` }} />
                      </div>
                      <b className="mono" style={{ textAlign: 'right' }}>{x.stock_coverage_pct}%</b>
                    </div>
                  ))}
                </div>

                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">LIVE WEBSOCKET BUS</div>
                      <h2 className="card-title">Real-Time Event Stream</h2>
                    </div>
                    <span className="tag neutral">{events.length} live</span>
                  </div>
                  <div className="feed-list" style={{ maxHeight: 280 }}>
                    {events.length ? events.map((e, i) => {
                      const cls =
                        e.type === 'order.rejected'
                          ? 'rejected'
                          : e.type === 'weather.updated'
                          ? 'weather'
                          : e.type === 'scenario.updated'
                          ? 'scenario'
                          : '';
                      return (
                        <div className={`feed-item ${cls}`} key={i}>
                          <div className="feed-top">
                            <span>{e.type || e.event_type || 'event'}</span>
                            <span style={{ color: '#6c80a6', fontWeight: 400 }}>
                              {e.event_time ? new Date(e.event_time).toLocaleTimeString('en-IN') : ''}
                            </span>
                          </div>
                          <div className="feed-body">{JSON.stringify(e.data || e.payload || {}).slice(0, 120)}</div>
                        </div>
                      );
                    }) : (
                      <div className="empty-state">Listening on <span className="mono">/ws/v1/quickcart</span>. Click <b>Run 5-Workflow Demo</b> to watch live events stream in.</div>
                    )}
                  </div>
                </div>
              </div>
            </div>
          )}

          {/* TAB 2: WORKFLOW & CHAOS STUDIO */}
          {tab === 'studio' && (
            <ScenarioStudio
              scenarioState={scenarioState}
              climate={climate}
              rejections={rejections}
              onRunScenario={runScenario}
              onSetClimate={setClimateMode}
            />
          )}

          {/* TAB 3: ORDERS & FLEET RADAR */}
          {tab === 'orders' && (
            <>
          <FleetRadarMap
            stores={stores}
            riders={riders}
            orders={overview?.orders || []}
            inventoryHealth={overview?.inventory_health || []}
            climate={climate}
          />
          <div className="view-enter grid-12">
              <div className="card">
                <div className="card-head">
                  <div>
                    <div className="card-eyebrow">REAL-TIME ORDER ORCHESTRATION</div>
                    <h2 className="card-title">Active Fulfillment Queue ({filteredOrders.length})</h2>
                  </div>
                  <button className="icon-btn primary" onClick={() => setTab('storefront')}>+ Place Order</button>
                </div>

                <div className="toolbar">
                  <input className="input grow" placeholder="Filter by Order ID, Store, or Rider…" value={orderSearch} onChange={(e) => setOrderSearch(e.target.value)} />
                  <select className="select" value={storeFilter} onChange={(e) => setStoreFilter(e.target.value)}>
                    <option value="all">All Stores</option>
                    {stores.map((s) => <option key={s.store_id} value={s.store_id}>{s.store_id}</option>)}
                  </select>
                  <select className="select" value={orderStatusFilter} onChange={(e) => setOrderStatusFilter(e.target.value)}>
                    <option value="all">All Statuses</option>
                    {STAGES.slice(0, 5).map((st) => <option key={st} value={st}>{st}</option>)}
                  </select>
                </div>

                <div className="table-wrap">
                  <table className="saas-table">
                    <thead>
                      <tr><th>Order & 6-Stage Progress</th><th>Store / Rider</th><th>Basket</th><th>ETA / SLA</th><th>Workflow Action</th></tr>
                    </thead>
                    <tbody>
                      {filteredOrders.length ? filteredOrders.map((o) => {
                        const next = NEXT_STATUS[o.status];
                        const sla = slaLabel(o.promised_by, clock);
                        const isBusy = busyOrderId === o.order_id;
                        const stageIdx = Math.max(0, STAGES.indexOf(o.status));
                        return (
                          <tr key={o.order_id}>
                            <td style={{ minWidth: 195 }}>
                              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8 }}>
                                <b className="mono">{o.order_id}</b>
                                <span className={`tag ${statusTagClass(o.status)}`}>{o.status}</span>
                              </div>
                              <div className="order-stepper" title={`Stage ${stageIdx + 1} of 6: ${o.status}`}>
                                {STAGES.map((st, idx) => (
                                  <div
                                    key={st}
                                    className={`stepper-seg ${idx < stageIdx ? 'done' : idx === stageIdx ? 'curr' : ''}`}
                                  />
                                ))}
                              </div>
                            </td>
                            <td>
                              <div className="mono">{o.selected_store_id}</div>
                              <div style={{ fontSize: 13, color: '#6c80a6' }}>{o.assigned_rider_id || 'Awaiting rider'}</div>
                            </td>
                            <td>
                              <div>{o.items?.length || 0} SKUs</div>
                              <div style={{ fontSize: 13, color: '#a9b9d9' }}>{money(o.cart_value)}</div>
                            </td>
                            <td>
                              <div className="mono">{o.predicted_delivery_minutes}m</div>
                              <div style={{ fontSize: 13, color: sla.overdue ? '#fda4af' : '#6ee7b7', fontWeight: 700 }}>{sla.text}</div>
                            </td>
                            <td>
                              <div style={{ display: 'flex', gap: 6 }}>
                                <button className="icon-btn primary" style={{ padding: '5px 10px', fontSize: 13 }} disabled={!next || isBusy} onClick={() => transitionOrder(o, next)}>
                                  {next ? `→ ${next.replace('_', ' ')}` : 'Done'}
                                </button>
                                {CANCELLABLE.has(o.status) && (
                                  <button className="icon-btn" style={{ padding: '5px 8px', fontSize: 13, color: '#fda4af' }} disabled={isBusy} onClick={() => transitionOrder(o, 'cancelled')}>
                                    Cancel
                                  </button>
                                )}
                              </div>
                            </td>
                          </tr>
                        );
                      }) : (
                        <tr><td colSpan="5" className="empty-state">No active orders. Launch a workflow in Studio or place a basket in Storefront.</td></tr>
                      )}
                    </tbody>
                  </table>
                </div>
              </div>

              <div className="card">
                <div className="card-head">
                  <div>
                    
                    <h2 className="card-title">Dark Stores & Live Riders</h2>
                  </div>
                  <span className="tag info">{riders.length} tracked</span>
                </div>
                <FleetMap
                  stores={stores}
                  riders={riders}
                  inventoryHealth={overview.inventory_health || []}
                  climate={climate}
                />

                <div style={{ marginTop: 16 }}>
                  <div className="card-eyebrow" style={{ marginBottom: 8 }}>LIVE RIDER FLEET</div>
                  <div className="table-wrap" style={{ maxHeight: 230, overflowY: 'auto' }}>
                    <table className="saas-table">
                      <thead><tr><th>Rider</th><th>Status</th><th>Speed</th><th>Assigned Order</th></tr></thead>
                      <tbody>
                        {riders.slice(0, 15).map((r) => (
                          <tr key={r.rider_id}>
                            <td className="mono">{r.rider_id}</td>
                            <td><span className={`tag ${r.status === 'assigned' ? 'warn' : 'ok'}`}>{r.status || 'available'}</span></td>
                            <td className="mono">{Number(r.speed_kmph || 0).toFixed(1)} km/h</td>
                            <td className="mono" style={{ color: '#6c80a6' }}>{r.assigned_order_id || '—'}</td>
                          </tr>
                        ))}
                        {!riders.length && <tr><td colSpan="4" className="empty-state">Waiting for live rider telemetry.</td></tr>}
                      </tbody>
                    </table>
                  </div>
                </div>
              </div>
            </div>
        </>
          )}

          {/* TAB 4: INVENTORY & RESTOCK */}
          {tab === 'inventory' && (
            <div className="view-enter">
              <div className="kpi-grid-4">
                <div className="kpi-card" style={{ '--accent': '#f59e0b' }}>
                  <div className="kpi-top"><span>Low-Stock Breaches</span><AlertTriangle size={14} /></div>
                  <div className="kpi-val"><AnimatedNumber value={overview.low_stock_count} /></div>
                  <div className="kpi-sub">At or below reorder threshold</div>
                </div>
                <div className="kpi-card" style={{ '--accent': '#6366f1' }}>
                  <div className="kpi-top"><span>Ranked Restock Actions</span><Box size={14} /></div>
                  <div className="kpi-val"><AnimatedNumber value={restock.length} /></div>
                  <div className="kpi-sub">Positive qty recommendations</div>
                </div>
                <div className="kpi-card" style={{ '--accent': '#06b6d4' }}>
                  <div className="kpi-top"><span>Forecast Mode</span><Sliders size={14} /></div>
                  <div className="kpi-val" style={{ fontSize: 19 }}>{forecast.live_coverage_ready ? 'LIVE 4H' : 'FALLBACK'}</div>
                  <div className="kpi-sub">Automated restock: disabled</div>
                </div>
                <div className="kpi-card" style={{ '--accent': '#10b981' }}>
                  <div className="kpi-top"><span>Selected Method</span><CheckCircle2 size={14} /></div>
                  <div className="kpi-val" style={{ fontSize: 17.5 }}>{forecast.selected_demand_method || 'recent4h_baseline'}</div>
                  <div className="kpi-sub">ML blend: {(Number(forecast.ensemble_ml_weight || 0) * 100).toFixed(1)}%</div>
                </div>
              </div>

              <div className="card">
                <div className="card-head">
                  <div>
                    <div className="card-eyebrow">DEMAND FORECASTING & REPLENISHMENT</div>
                    <h2 className="card-title">Ranked Restock Recommendations ({filteredRestock.length})</h2>
                    <p className="card-desc">Click any row to open the slide-over governance & safety-stock inspector.</p>
                  </div>
                  <button className="icon-btn primary" onClick={() => setAdjustModal({})}>
                    <PackagePlus size={14} /> Manual Stock Event
                  </button>
                </div>

                <div className="toolbar">
                  <input className="input grow" placeholder="Search store or SKU…" value={restockSearch} onChange={(e) => setRestockSearch(e.target.value)} />
                  <select className="select" value={storeFilter} onChange={(e) => setStoreFilter(e.target.value)}>
                    <option value="all">All Stores</option>
                    {stores.map((s) => <option key={s.store_id} value={s.store_id}>{s.store_id}</option>)}
                  </select>
                  <select className="select" value={restockSourceFilter} onChange={(e) => setRestockSourceFilter(e.target.value)}>
                    <option value="all">All Sources</option>
                    <option value="live">Live Forecast</option>
                    <option value="historical_fallback">Historical Fallback</option>
                  </select>
                </div>

                <div className="table-wrap">
                  <table className="saas-table">
                    <thead>
                      <tr><th>Store / SKU</th><th>Available / Safety</th><th>4h Forecast</th><th>Recommended</th><th>Source & Coverage</th><th>Inspect</th></tr>
                    </thead>
                    <tbody>
                      {filteredRestock.slice(0, 40).map((x) => {
                        const isLive = x.forecast_source === 'live';
                        const cov = (x.coverage_status || (isLive ? 'live_complete' : 'incomplete_coverage')).replace(/_/g, ' ');
                        return (
                          <tr key={`${x.store_id}-${x.sku_id}`} style={{ cursor: 'pointer' }} onClick={() => setInspectItem(x)}>
                            <td className="mono"><b>{x.store_id}</b> / {x.sku_id}</td>
                            <td className="mono">{x.available_stock} / {x.safety_stock}</td>
                            <td className="mono">{Number(x.predicted_units_4h || 0).toFixed(1)} u</td>
                            <td><span className="tag warn">+{x.recommended_restock_qty} units</span></td>
                            <td>
                              <span className={`tag ${isLive ? 'ok' : 'warn'}`}>{isLive ? 'LIVE' : 'HISTORICAL ADVISORY'}</span>{' '}
                              <span className="tag neutral" style={{ textTransform: 'capitalize' }}>{cov}</span>
                            </td>
                            <td>
                              <button className="icon-btn" style={{ padding: '5px 9px', fontSize: 13 }} onClick={(e) => { e.stopPropagation(); setInspectItem(x); }}>
                                Inspect
                              </button>
                            </td>
                          </tr>
                        );
                      })}
                      {!filteredRestock.length && <tr><td colSpan="6" className="empty-state">No restock recommendations match filters.</td></tr>}
                    </tbody>
                  </table>
                </div>
              </div>
            </div>
          )}

          {/* TAB 5: STREAMING, ML & SAARTHI TELEMETRY */}
          {tab === 'telemetry' && (
            <div className="view-enter">
              <div className="grid-2">
                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">SAARTHI LIVE GRADER TELEMETRY</div>
                      <h2 className="card-title">Live 10-Second Beacon Payload</h2>
                    </div>
                    <span className={`tag ${beaconOk ? 'ok' : 'err'}`}>
                      {beaconOk ? `CONNECTED (#${beacon.push_count})` : (beacon.status || 'ERROR').toUpperCase()}
                    </span>
                  </div>
                  {beacon.error && <div className="toast error" style={{ marginBottom: 12 }}>{beacon.error}</div>}
                  <div className="kv-grid">
                    {Object.entries(bm).map(([k, v]) => (
                      <div className="kv-item" key={k}>
                        <span className="mono">{k}</span>
                        <b>{typeof v === 'number' ? v.toLocaleString('en-IN') : String(v)}</b>
                      </div>
                    ))}
                  </div>
                  <div style={{ marginTop: 12, fontSize: 13.5, color: '#6c80a6' }}>
                    Last push: {beacon.last_sent_ts ? new Date(beacon.last_sent_ts * 1000).toLocaleString('en-IN') : 'Pending'} · Team 5 · Hack 1
                  </div>
                </div>

                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">FORECAST & ML GOVERNANCE</div>
                      <h2 className="card-title">4-Hour Readiness & Model Provenance</h2>
                    </div>
                    <span className={`tag ${forecast.live_coverage_ready ? 'ok' : 'warn'}`}>
                      {forecast.live_coverage_ready ? 'LIVE READY' : 'HISTORICAL FALLBACK'}
                    </span>
                  </div>

                  <div className="kv-grid" style={{ marginBottom: 12 }}>
                    <div className="kv-item"><span>Forecast Rows</span><b>{Number(forecast.forecast_rows || 0).toLocaleString('en-IN')}</b></div>
                    <div className="kv-item"><span>Coverage</span><b>{Number(forecast.coverage_minutes || 0).toFixed(1)} / 240m</b></div>
                    <div className="kv-item"><span>Live / Fallback</span><b>{forecast.source_counts?.live || 0} / {forecast.source_counts?.historical_fallback || 0}</b></div>
                    <div className="kv-item"><span>ML Blend Weight</span><b>{(Number(forecast.ensemble_ml_weight || 0) * 100).toFixed(1)}%</b></div>
                  </div>

                  <div style={{ display: 'flex', flexDirection: 'column', gap: 7, fontSize: 14, marginBottom: 12 }}>
                    <div className="mini-stat"><span>Selected Demand Method</span><b>{forecast.selected_demand_method || 'recent4h_baseline'}</b></div>
                    <div className="mini-stat"><span>Aggregation Status</span><b>{aggregation.status || 'unknown'}</b></div>
                    <div className="mini-stat"><span>Latest Processed Event</span><b>{aggregation.latest_event_time ? new Date(aggregation.latest_event_time).toLocaleString('en-IN') : 'Not observed'}</b></div>
                    <div className="mini-stat"><span>Last Spark Microbatch</span><b>{aggregation.last_batch_at ? new Date(aggregation.last_batch_at).toLocaleString('en-IN') : 'Not observed'}</b></div>
                  </div>

                  {(forecast.coverage_reasons || []).length > 0 && (
                    <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap', marginBottom: 12 }}>
                      {(forecast.coverage_reasons || []).map((r) => (
                        <span className="tag warn" key={r}>{r.replace(/_/g, ' ')}</span>
                      ))}
                    </div>
                  )}

                  <div className={`notice-box ${forecast.live_coverage_ready ? 'ok' : ''}`}>
                    {forecast.live_coverage_ready
                      ? 'All live coverage, event freshness, and Spark batch freshness gates passed.'
                      : 'Demand forecast uses historical same-hour baseline (ML blend = 0% because MAE 0.306 vs baseline 0.259). Automated restocking remains disabled until live coverage passes.'}
                  </div>
                </div>
              </div>

              <div className="grid-2">
                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">KAFKA & OUTBOX INFRASTRUCTURE</div>
                      <h2 className="card-title">Topic Offsets & Reliability Counters</h2>
                    </div>
                  </div>
                  <div className="kv-grid" style={{ marginBottom: 12 }}>
                    {Object.entries(telemetry.kafka_topics || {}).map(([topic, count]) => (
                      <div className="kv-item" key={topic}>
                        <span className="mono">{topic}</span>
                        <b>{Number(count).toLocaleString('en-IN')}</b>
                      </div>
                    ))}
                  </div>
                  <div className="kv-grid">
                    <div className="kv-item"><span>Outbox Stream Len</span><b>{telemetry.outbox_length ?? 0}</b></div>
                    <div className="kv-item"><span>Outbox Pending</span><b>{telemetry.outbox_pending ?? 0}</b></div>
                    <div className="kv-item"><span>Duplicate Deduped</span><b>{metrics.duplicate_events ?? 0}</b></div>
                    <div className="kv-item"><span>Dead-Letter (DLQ)</span><b>{telemetry.dlq_count ?? 0}</b></div>
                  </div>
                </div>

                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">PYSPARK STRUCTURED STREAMING</div>
                      <h2 className="card-title">5-Minute Store Order Funnel</h2>
                    </div>
                    <span className="tag info">{streaming.aggregation_batches || 0} batches</span>
                  </div>
                  <div className="table-wrap">
                    <table className="saas-table">
                      <thead><tr><th>Store</th><th>Orders (5m)</th><th>Revenue</th><th>Window Start</th></tr></thead>
                      <tbody>
                        {(streaming.stores || []).slice(0, 12).map((x) => (
                          <tr key={x.store_id}>
                            <td className="mono"><b>{x.store_id}</b></td>
                            <td className="mono">{x.orders}</td>
                            <td className="mono">{money(x.revenue_inr)}</td>
                            <td className="mono" style={{ color: '#6c80a6' }}>
                              {x.window_start ? new Date(x.window_start).toLocaleTimeString('en-IN') : '—'}
                            </td>
                          </tr>
                        ))}
                        {!(streaming.stores || []).length && <tr><td colSpan="4" className="empty-state">Waiting for PySpark five-minute window aggregates.</td></tr>}
                      </tbody>
                    </table>
                  </div>
                </div>
              </div>
            </div>
          )}

          {/* TAB 6: CUSTOMER STOREFRONT */}
          {tab === 'storefront' && (
            <div className="view-enter grid-12">
              <div className="card">
                <div className="card-head">
                  <div>
                    <div className="card-eyebrow">CUSTOMER QUICK-COMMERCE APP</div>
                    <h2 className="card-title">Live Grocery Catalogue ({products.length} SKUs)</h2>
                  </div>
                  <span className="tag ok">Atomic Redis Lua Reservation</span>
                </div>

                <div className="toolbar">
                  <input className="input grow" placeholder="Search items, brands, SKU ID, or category…" value={skuQuery} onChange={(e) => setSkuQuery(e.target.value)} />
                </div>

                <div className="chip-row">
                  {categories.map((cat) => (
                    <button key={cat} className={`chip ${categoryFilter === cat ? 'active' : ''}`} onClick={() => setCategoryFilter(cat)}>
                      {cat}
                    </button>
                  ))}
                </div>

                <div className="product-grid">
                  {filteredProducts.map((p) => {
                    const qty = cart[p.sku_id] || 0;
                    const oos = p.is_available_anywhere === false;
                    return (
                      <div className="product-card" key={p.sku_id}>
                        <div>
                          <div className="product-cat">{p.category || 'Grocery'}</div>
                          <div className="product-name">{p.product_name}</div>
                          <div className="product-meta">{p.sku_id} · {p.pack_size || 'Standard'}</div>
                          <div style={{ marginTop: 6 }}>
                            {oos ? <span className="tag err">Out of stock</span> : <span className="tag ok">{p.stores_with_stock} stores · {p.available_units} units</span>}
                          </div>
                        </div>
                        <div className="product-foot">
                          <span className="product-price">{money(p.list_price_inr)}</span>
                          {qty > 0 ? (
                            <div className="qty-ctrl">
                              <button className="qty-btn" onClick={() => adjustCart(p.sku_id, -1)}>−</button>
                              <b className="mono">{qty}</b>
                              <button className="qty-btn" onClick={() => adjustCart(p.sku_id, 1)}>+</button>
                            </div>
                          ) : (
                            <button className="icon-btn primary" style={{ padding: '6px 12px', fontSize: 14 }} disabled={oos} onClick={() => adjustCart(p.sku_id, 1)}>
                              + Add
                            </button>
                          )}
                        </div>
                      </div>
                    );
                  })}
                </div>
              </div>

              <div className="card" style={{ position: 'sticky', top: 82 }}>
                <div className="card-head">
                  <div>
                    <div className="card-eyebrow">INSTANT CHECKOUT</div>
                    <h2 className="card-title">Basket & Delivery Pin</h2>
                  </div>
                  <span className="tag info">{cartItems.length} SKUs</span>
                </div>

                <div style={{ marginBottom: 14 }}>
                  <div style={{ fontSize: 13.5, color: '#a9b9d9', marginBottom: 6, display: 'flex', alignItems: 'center', gap: 5 }}>
                    <MapPin size={13} /> Quick Mumbai Presets
                  </div>
                  <div className="chip-row" style={{ marginBottom: 10 }}>
                    {DELIVERY_PRESETS.map((p) => (
                      <button key={p.label} className={`chip ${lat === p.lat && lon === p.lon ? 'active' : ''}`} onClick={() => { setLat(p.lat); setLon(p.lon); }}>
                        {p.label}
                      </button>
                    ))}
                  </div>
                  <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 10 }}>
                    <div className="form-group" style={{ marginBottom: 0 }}>
                      <label>Latitude</label>
                      <input className="input" value={lat} onChange={(e) => setLat(e.target.value)} />
                    </div>
                    <div className="form-group" style={{ marginBottom: 0 }}>
                      <label>Longitude</label>
                      <input className="input" value={lon} onChange={(e) => setLon(e.target.value)} />
                    </div>
                  </div>
                </div>

                <div style={{ borderTop: '1px solid rgba(99,132,209,0.16)', paddingTop: 12, marginBottom: 14 }}>
                  {cartItems.length ? cartItems.map((item) => {
                    const prod = products.find((p) => p.sku_id === item.sku_id);
                    return (
                      <div key={item.sku_id} style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', padding: '7px 0', borderBottom: '1px solid rgba(99,132,209,0.1)', fontSize: 14.5 }}>
                        <div>
                          <b>{prod?.product_name || item.sku_id}</b>
                          <div style={{ fontSize: 13, color: '#6c80a6' }}>{item.quantity} × {money(prod?.list_price_inr)}</div>
                        </div>
                        <div className="qty-ctrl">
                          <button className="qty-btn" onClick={() => adjustCart(item.sku_id, -1)}>−</button>
                          <button className="qty-btn" onClick={() => adjustCart(item.sku_id, 1)}>+</button>
                        </div>
                      </div>
                    );
                  }) : (
                    <div className="empty-state">Add items to test live dark-store routing, climate safety checks & ETA inference.</div>
                  )}
                </div>

                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 14 }}>
                  <span style={{ color: '#a9b9d9', fontSize: 15 }}>Estimated Total</span>
                  <b style={{ fontSize: 21, fontFamily: 'Plus Jakarta Sans' }}>{money(cartTotal)}</b>
                </div>

                <button className="icon-btn primary" style={{ width: '100%', justifyContent: 'center', padding: '12px 16px', fontSize: 15.5 }} disabled={!cartItems.length || placingOrder} onClick={placeOrder}>
                  {placingOrder ? 'Routing to Nearest Dark Store…' : isStorm ? 'Test Order Under Storm Halt' : 'Place Live Order'}
                </button>

                {/* Stretch Goal (+5 Bonus): Live Frequently Bought Together Engine */}
                <div style={{ marginTop: 18, paddingTop: 14, borderTop: '1px solid rgba(99,132,209,0.2)' }}>
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 8 }}>
                    <div style={{ display: 'flex', alignItems: 'center', gap: 6, fontSize: 13.5, fontWeight: 700, color: '#fcd34d' }}>
                      <Sparkles size={13} />
                      {fbtData.mode === 'frequently_bought_together' ? 'FREQUENTLY BOUGHT TOGETHER' : 'POPULAR BASKET STARTERS'}
                    </div>
                    <span className="tag warn">{fbtData.latency_ms ?? 0} ms</span>
                  </div>
                  <div style={{ fontSize: 13, color: '#8ea4cf', marginBottom: 10 }}>
                    Mined from {Number(fbtData.model_summary?.orders_analyzed || 0).toLocaleString('en-IN')} orders ({Number(fbtData.model_summary?.total_directed_rules || 0).toLocaleString('en-IN')} association rules + live co-purchases)
                  </div>
                  <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
                    {(fbtData.recommendations || []).length ? (
                      fbtData.recommendations.map((rec) => (
                        <div
                          key={rec.sku_id}
                          style={{
                            display: 'flex',
                            justifyContent: 'space-between',
                            alignItems: 'center',
                            gap: 8,
                            padding: '9px 10px',
                            borderRadius: 10,
                            background: 'rgba(245,158,11,0.07)',
                            border: '1px solid rgba(245,158,11,0.24)',
                          }}
                        >
                          <div style={{ minWidth: 0 }}>
                            <div style={{ fontSize: 14.5, fontWeight: 600, color: '#f3f6ff', whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' }}>
                              {rec.product_name}
                            </div>
                            <div style={{ fontSize: 12.5, color: '#fcd34d', marginTop: 2 }}>
                              {rec.reason} · {money(rec.list_price_inr)}
                            </div>
                          </div>
                          <button
                            className="icon-btn primary"
                            style={{ padding: '5px 10px', fontSize: 13, flexShrink: 0 }}
                            onClick={() => adjustCart(rec.sku_id, 1)}
                          >
                            + Add
                          </button>
                        </div>
                      ))
                    ) : (
                      <div style={{ fontSize: 13.5, color: '#6c80a6' }}>
                        Add items to see real-time co-purchased basket recommendations.
                      </div>
                    )}
                  </div>
                </div>

                {lastCustomerOrder && (
                  <div className="notice-box ok" style={{ marginTop: 14 }}>
                    <div style={{ display: 'flex', justifyContent: 'space-between', fontWeight: 700 }}>
                      <span className="mono">{lastCustomerOrder.order_id}</span>
                      <span>{lastCustomerOrder.status.toUpperCase()}</span>
                    </div>
                    <div style={{ marginTop: 4 }}>
                      Store {lastCustomerOrder.selected_store_id} · ETA {lastCustomerOrder.predicted_delivery_minutes} min
                    </div>
                  </div>
                )}
              </div>
            </div>
          )}
        </main>
      </div>

      <RestockInspectorDrawer item={inspectItem} onClose={() => setInspectItem(null)} onOpenRestockModal={(preset) => setAdjustModal(preset)} />
      {adjustModal && <StockAdjustModal initial={adjustModal} stores={stores} onClose={() => setAdjustModal(null)} onSubmit={submitInventoryAdjustment} />}
    </div>
  );
}
