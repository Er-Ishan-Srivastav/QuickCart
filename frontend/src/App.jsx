import React, { useCallback, useEffect, useMemo, useState } from 'react';
import {
  Activity, AlertTriangle, Box, CheckCircle2, Cpu, Layers, LayoutDashboard,
  MapPin, PackagePlus, Radio, RefreshCw, ShoppingBag, ShoppingCart,
  Sliders, Truck, X, Zap,
} from 'lucide-react';
import { FleetMap, LiveAreaChart } from './components/SparkCharts.jsx';
import { RestockInspectorDrawer, StockAdjustModal } from './components/RestockDrawer.jsx';

const API = import.meta.env.VITE_API_URL || 'http://localhost:8000';
const money = (n) =>
  new Intl.NumberFormat('en-IN', { style: 'currency', currency: 'INR', maximumFractionDigits: 0 }).format(Number(n || 0));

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
  { id: 'orders', label: 'Orders & Fleet', icon: Truck },
  { id: 'inventory', label: 'Inventory & Restock', icon: Box },
  { id: 'telemetry', label: 'Streaming, ML & Saarthi', icon: Cpu },
  { id: 'storefront', label: 'Customer Storefront', icon: ShoppingBag },
];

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
      const [s, o, m, rr, rs, st, fh, tel] = await Promise.all([
        fetch(`${API}/api/v1/stores`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/overview`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/metrics`).then((x) => x.json()),
        fetch(`${API}/api/v1/riders`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/restock?limit=100`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/streaming`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/forecast-health`).then((x) => x.json()),
        fetch(`${API}/api/v1/ops/telemetry`).then((x) => x.json()),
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
      showToast('API unreachable. Verify Docker containers are running on port 8000.', true);
    }
  }, [showToast]);

  useEffect(() => {
    reload();
    loadProducts();
    const poll = setInterval(reload, 5000);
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
            setEvents((old) => [{ ...evt, _rx: Date.now() }, ...old].slice(0, 30));
            if (evt.type === 'order.created' || evt.type === 'order.updated') {
              const order = evt.data;
              if (order?.order_id) {
                setOrders((old) => {
                  const next = [order, ...old.filter((x) => x.order_id !== order.order_id)];
                  return ['delivered', 'cancelled'].includes(order.status)
                    ? next.filter((x) => x.order_id !== order.order_id)
                    : next.slice(0, 120);
                });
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

  return (
    <div className="saas-shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark"><Zap size={19} /></div>
          <div>
            <div className="brand-title">QuickCart Cloud</div>
            <div className="brand-sub">Team 5 · Ops OS v2.0</div>
          </div>
        </div>

        <div className="env-card">
          <div className="env-card-top">
            <span>MMR Dark-Store Fleet</span>
            <span className="tag ok">{stores.length || 20} LIVE</span>
          </div>
          <div className="env-card-sub">3-Broker Kafka KRaft · PySpark 3.5 · Redis 7.4</div>
        </div>

        <div className="nav-section-label">Workspaces</div>
        <nav className="nav-list">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            let badge = null;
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

        <div className="sidebar-footer">
          <div className="mini-stat"><span>Saarthi Beacon</span><b>{beaconOk ? `OK (#${beacon.push_count || 0})` : (beacon.status || 'init')}</b></div>
          <div className="mini-stat"><span>Kafka Total Msgs</span><b>{Number(bm.produced_total || 0).toLocaleString('en-IN')}</b></div>
          <div className="mini-stat"><span>Gold Lake Rows</span><b>{Number(bm.gold_rows || 0).toLocaleString('en-IN')}</b></div>
          <div className="mini-stat"><span>DLQ Count</span><b>{telemetry.dlq_count ?? 0}</b></div>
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
              className={`pill clickable ${beaconOk ? 'ok' : 'err'}`}
              onClick={() => setTab('telemetry')}
              title={beacon.error || 'Saarthi live telemetry beacon'}
            >
              <Radio size={13} />
              {beaconOk ? `SAARTHI LIVE #${beacon.push_count}` : `BEACON: ${(beacon.status || 'INIT').toUpperCase()}`}
            </button>

            <span className={`pill ${wsConnected ? 'ok' : 'warn'}`}>
              <i className={`dot ${wsConnected ? 'pulse' : ''}`} />
              {wsConnected ? 'WS STREAM LIVE' : 'WS RECONNECTING'}
            </span>

            <button className="icon-btn" onClick={() => setAdjustModal({})}>
              <PackagePlus size={14} /> Adjust Stock
            </button>
            <button className="icon-btn" onClick={reload}>
              <RefreshCw size={14} /> Refresh
            </button>
          </div>
        </header>

        <main className="content">
          {toast && (
            <div className={`toast ${toast.isError ? 'error' : ''}`}>
              <span>{toast.text}</span>
              <button onClick={() => setToast(null)} aria-label="Dismiss"><X size={15} /></button>
            </div>
          )}

          {tab === 'overview' && (
            <>
              <div className="kpi-grid">
                <div className="kpi-card">
                  <div className="kpi-top"><span>Active Orders</span><ShoppingCart size={14} /></div>
                  <div className="kpi-val">{overview.active_orders ?? 0}</div>
                  <div className="kpi-sub">{metrics.orders_accepted ?? 0} total accepted</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-top"><span>Live Throughput</span><Activity size={14} /></div>
                  <div className="kpi-val">{bm.kafka_eps ?? metrics.events_per_second_10s_avg ?? 0}<span style={{ fontSize: 13, fontWeight: 600 }}> /s</span></div>
                  <div className="kpi-sub">10s avg: {metrics.events_per_second_10s_avg ?? 0} eps</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-top"><span>Consumer Lag</span><Layers size={14} /></div>
                  <div className="kpi-val">{bm.lag ?? metrics.consumer_lag ?? 0}</div>
                  <div className="kpi-sub">{bm.partitions || 12} Kafka partitions</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-top"><span>Event → UI p95</span><Zap size={14} /></div>
                  <div className="kpi-val">{metrics.event_to_websocket_p95_ms ?? 0}<span style={{ fontSize: 13, fontWeight: 600 }}> ms</span></div>
                  <div className="kpi-sub">Target: &lt; 3,000 ms</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-top"><span>AI ETA p95</span><Cpu size={14} /></div>
                  <div className="kpi-val">{metrics.ai_scoring_p95_ms ?? 0}<span style={{ fontSize: 13, fontWeight: 600 }}> ms</span></div>
                  <div className="kpi-sub">Synthetic HGB model</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-top"><span>Low-Stock SKUs</span><AlertTriangle size={14} /></div>
                  <div className="kpi-val">{overview.low_stock_count ?? 0}</div>
                  <div className="kpi-sub">{riders.length} riders online</div>
                </div>
              </div>

              <div className="topo-strip">
                <div className="topo-node">
                  <div className="topo-node-top"><span>1. API & Redis Hot</span><span className="tag ok">ONLINE</span></div>
                  <div className="topo-metric">{bm.hot_writes_ps ?? 0} cmd/s</div>
                  <div className="topo-sub">Outbox pending: {telemetry.outbox_pending ?? 0}</div>
                </div>
                <div className="topo-node">
                  <div className="topo-node-top"><span>2. Kafka 3-Broker</span><span className="tag ok">KRaft</span></div>
                  <div className="topo-metric">{Number(bm.produced_total || 0).toLocaleString('en-IN')} msgs</div>
                  <div className="topo-sub">5 topics · RF=3 · ISR≥2</div>
                </div>
                <div className="topo-node">
                  <div className="topo-node-top"><span>3. PySpark 5m Agg</span><span className={`tag ${aggregation.status === 'running' ? 'ok' : 'warn'}`}>{(aggregation.status || 'WAIT').toUpperCase()}</span></div>
                  <div className="topo-metric">{streaming.aggregation_batches ?? 0} batches</div>
                  <div className="topo-sub">{metrics.spark_processed ?? 0} rows processed</div>
                </div>
                <div className="topo-node">
                  <div className="topo-node-top"><span>4. Demand Forecast</span><span className={`tag ${forecast.live_coverage_ready ? 'ok' : 'warn'}`}>{forecast.live_coverage_ready ? 'LIVE' : 'FALLBACK'}</span></div>
                  <div className="topo-metric">{Number(forecast.forecast_rows || 0).toLocaleString('en-IN')} SKUs</div>
                  <div className="topo-sub">{Number(forecast.coverage_minutes || 0).toFixed(1)} / 240 min</div>
                </div>
                <div className="topo-node">
                  <div className="topo-node-top"><span>5. Saarthi Beacon</span><span className={`tag ${beaconOk ? 'ok' : 'err'}`}>{beaconOk ? 'SYNCED' : 'CHECK'}</span></div>
                  <div className="topo-metric">#{beacon.push_count || 0} pushes</div>
                  <div className="topo-sub">Team 5 · 10s cadence</div>
                </div>
              </div>

              <div className="grid-2">
                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">REAL-TIME STREAM TELEMETRY</div>
                      <h2 className="card-title">Pipeline Throughput (Events / sec)</h2>
                    </div>
                    <span className="tag info">5s rolling</span>
                  </div>
                  <LiveAreaChart data={history} valueKey="eps" color="#6366f1" unit=" eps" />
                </div>

                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">END-TO-END LATENCY SLA</div>
                      <h2 className="card-title">Event → WebSocket Push p95 (ms)</h2>
                    </div>
                    <span className="tag ok">SLA &lt; 3000ms</span>
                  </div>
                  <LiveAreaChart data={history} valueKey="e2e" color="#10b981" unit=" ms" />
                </div>
              </div>

              <div className="grid-12">
                <div className="card">
                  <div className="card-head">
                    <div>
                      <div className="card-eyebrow">DARK-STORE NETWORK HEALTH</div>
                      <h2 className="card-title">Stock Coverage by Store (Lowest First)</h2>
                    </div>
                    <button className="icon-btn" onClick={() => setTab('inventory')}>Full Inventory →</button>
                  </div>
                  {(overview.inventory_health || []).slice(0, 10).map((x) => (
                    <div className="bar-row" key={x.store_id}>
                      <div>
                        <b className="mono">{x.store_id}</b>
                        <div style={{ fontSize: 10.5, color: '#6c7f9e' }}>{x.low_stock_skus} low · {x.out_of_stock_skus} OOS</div>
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
                    <span className="tag neutral">{events.length} buffered</span>
                  </div>
                  <div className="feed-list">
                    {events.length ? events.map((e, i) => (
                      <div className="feed-item" key={i}>
                        <div className="feed-top">
                          <span>{e.type || e.event_type || 'event'}</span>
                          <span style={{ color: '#6c7f9e', fontWeight: 400 }}>
                            {e.event_time ? new Date(e.event_time).toLocaleTimeString('en-IN') : ''}
                          </span>
                        </div>
                        <div className="feed-body">{JSON.stringify(e.data || e.payload || {}).slice(0, 140)}</div>
                      </div>
                    )) : (
                      <div className="empty-state">Listening on <span className="mono">/ws/v1/quickcart</span>.</div>
                    )}
                  </div>
                </div>
              </div>
            </>
          )}

          {tab === 'orders' && (
            <div className="grid-12">
              <div className="card">
                <div className="card-head">
                  <div>
                    <div className="card-eyebrow">ORDER ORCHESTRATION</div>
                    <h2 className="card-title">Active Fulfillment Queue ({filteredOrders.length})</h2>
                  </div>
                  <button className="icon-btn primary" onClick={() => setTab('storefront')}>+ New Order</button>
                </div>

                <div className="toolbar">
                  <input className="input grow" placeholder="Filter by Order ID, Store, or Rider…" value={orderSearch} onChange={(e) => setOrderSearch(e.target.value)} />
                  <select className="select" value={storeFilter} onChange={(e) => setStoreFilter(e.target.value)}>
                    <option value="all">All Stores</option>
                    {stores.map((s) => <option key={s.store_id} value={s.store_id}>{s.store_id}</option>)}
                  </select>
                  <select className="select" value={orderStatusFilter} onChange={(e) => setOrderStatusFilter(e.target.value)}>
                    <option value="all">All Statuses</option>
                    <option value="accepted">accepted</option>
                    <option value="picking">picking</option>
                    <option value="packed">packed</option>
                    <option value="rider_assigned">rider_assigned</option>
                    <option value="picked_up">picked_up</option>
                  </select>
                </div>

                <div className="table-wrap">
                  <table className="saas-table">
                    <thead>
                      <tr><th>Order ID</th><th>Store / Rider</th><th>Basket</th><th>Status</th><th>ETA / SLA</th><th>Workflow</th></tr>
                    </thead>
                    <tbody>
                      {filteredOrders.length ? filteredOrders.map((o) => {
                        const next = NEXT_STATUS[o.status];
                        const sla = slaLabel(o.promised_by, clock);
                        const isBusy = busyOrderId === o.order_id;
                        return (
                          <tr key={o.order_id}>
                            <td className="mono"><b>{o.order_id}</b></td>
                            <td>
                              <div className="mono">{o.selected_store_id}</div>
                              <div style={{ fontSize: 11, color: '#6c7f9e' }}>{o.assigned_rider_id || 'Unassigned'}</div>
                            </td>
                            <td>
                              <div>{o.items?.length || 0} SKUs</div>
                              <div style={{ fontSize: 11, color: '#a5b4cf' }}>{money(o.cart_value)}</div>
                            </td>
                            <td><span className={`tag ${statusTagClass(o.status)}`}>{o.status}</span></td>
                            <td>
                              <div className="mono">{o.predicted_delivery_minutes}m</div>
                              <div style={{ fontSize: 11, color: sla.overdue ? '#fda4af' : '#6ee7b7', fontWeight: 600 }}>{sla.text}</div>
                            </td>
                            <td>
                              <div style={{ display: 'flex', gap: 6 }}>
                                <button className="icon-btn primary" style={{ padding: '5px 9px', fontSize: 11 }} disabled={!next || isBusy} onClick={() => transitionOrder(o, next)}>
                                  {next ? `→ ${next.replace('_', ' ')}` : 'Terminal'}
                                </button>
                                {CANCELLABLE.has(o.status) && (
                                  <button className="icon-btn" style={{ padding: '5px 8px', fontSize: 11, color: '#fda4af' }} disabled={isBusy} onClick={() => transitionOrder(o, 'cancelled')}>
                                    Cancel
                                  </button>
                                )}
                              </div>
                            </td>
                          </tr>
                        );
                      }) : (
                        <tr><td colSpan="6" className="empty-state">No active orders match the current filter.</td></tr>
                      )}
                    </tbody>
                  </table>
                </div>
              </div>

              <div className="card">
                <div className="card-head">
                  <div>
                    <div className="card-eyebrow">GEOSPATIAL FLEET VISUAL</div>
                    <h2 className="card-title">Stores & Live Riders</h2>
                  </div>
                  <span className="tag info">{riders.length} tracked</span>
                </div>
                <FleetMap stores={stores} riders={riders} />

                <div style={{ marginTop: 16 }}>
                  <div className="card-eyebrow" style={{ marginBottom: 8 }}>RECENT RIDER TELEMETRY</div>
                  <div className="table-wrap" style={{ maxHeight: 240, overflowY: 'auto' }}>
                    <table className="saas-table">
                      <thead><tr><th>Rider</th><th>Status</th><th>Speed</th><th>Order</th></tr></thead>
                      <tbody>
                        {riders.slice(0, 15).map((r) => (
                          <tr key={r.rider_id}>
                            <td className="mono">{r.rider_id}</td>
                            <td><span className={`tag ${r.status === 'assigned' ? 'warn' : 'ok'}`}>{r.status || 'available'}</span></td>
                            <td className="mono">{Number(r.speed_kmph || 0).toFixed(1)} km/h</td>
                            <td className="mono" style={{ color: '#6c7f9e' }}>{r.assigned_order_id || '—'}</td>
                          </tr>
                        ))}
                        {!riders.length && <tr><td colSpan="4" className="empty-state">Waiting for live rider telemetry.</td></tr>}
                      </tbody>
                    </table>
                  </div>
                </div>
              </div>
            </div>
          )}

          {tab === 'inventory' && (
            <>
              <div className="kpi-grid-4">
                <div className="kpi-card">
                  <div className="kpi-top"><span>Low-Stock Breaches</span><AlertTriangle size={14} /></div>
                  <div className="kpi-val">{overview.low_stock_count ?? 0}</div>
                  <div className="kpi-sub">At or below reorder point</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-top"><span>Ranked Restock Actions</span><Box size={14} /></div>
                  <div className="kpi-val">{restock.length}</div>
                  <div className="kpi-sub">Positive qty recommendations</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-top"><span>Forecast Mode</span><Sliders size={14} /></div>
                  <div className="kpi-val" style={{ fontSize: 18 }}>{forecast.live_coverage_ready ? 'LIVE 4H' : 'FALLBACK'}</div>
                  <div className="kpi-sub">Automated restock: disabled</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-top"><span>Selected Method</span><CheckCircle2 size={14} /></div>
                  <div className="kpi-val" style={{ fontSize: 16 }}>{forecast.selected_demand_method || 'recent4h_baseline'}</div>
                  <div className="kpi-sub">ML blend: {(Number(forecast.ensemble_ml_weight || 0) * 100).toFixed(1)}%</div>
                </div>
              </div>

              <div className="card">
                <div className="card-head">
                  <div>
                    <div className="card-eyebrow">DEMAND FORECASTING & REPLENISHMENT</div>
                    <h2 className="card-title">Ranked Restock Recommendations ({filteredRestock.length})</h2>
                    <p className="card-desc">Click any row to inspect provenance, coverage status, and safety-stock math.</p>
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
                      <tr><th>Store / SKU</th><th>Available / Safety</th><th>4h Forecast</th><th>Recommended</th><th>Source & Coverage</th><th>Action</th></tr>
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
                              <button className="icon-btn" style={{ padding: '5px 9px', fontSize: 11 }} onClick={(e) => { e.stopPropagation(); setInspectItem(x); }}>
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

              <div className="card">
                <div className="card-head">
                  <div>
                    <div className="card-eyebrow">THRESHOLD ALERTS</div>
                    <h2 className="card-title">Low-Stock Breaches ({(overview.low_stock || []).length})</h2>
                  </div>
                </div>
                <div className="table-wrap">
                  <table className="saas-table">
                    <thead><tr><th>Store</th><th>SKU</th><th>Available</th><th>Reorder Point</th><th>Quick Replenish</th></tr></thead>
                    <tbody>
                      {(overview.low_stock || []).slice(0, 20).map((x) => (
                        <tr key={`${x.store_id}-${x.sku_id}`}>
                          <td className="mono">{x.store_id}</td>
                          <td className="mono">{x.sku_id}</td>
                          <td><span className={`tag ${x.available === 0 ? 'err' : 'warn'}`}>{x.available} units</span></td>
                          <td className="mono">{x.reorder_point ?? '—'}</td>
                          <td>
                            <button className="icon-btn" style={{ padding: '5px 9px', fontSize: 11 }} onClick={() => setAdjustModal({ store_id: x.store_id, sku_id: x.sku_id, quantity_delta: 20, reason: 'manual_restock' })}>
                              +20 Restock
                            </button>
                          </td>
                        </tr>
                      ))}
                      {!(overview.low_stock || []).length && <tr><td colSpan="5" className="empty-state">No reorder threshold breaches detected.</td></tr>}
                    </tbody>
                  </table>
                </div>
              </div>
            </>
          )}

          {tab === 'telemetry' && (
            <>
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
                  <div style={{ marginTop: 12, fontSize: 11.5, color: '#6c7f9e' }}>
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

                  <div style={{ display: 'flex', flexDirection: 'column', gap: 7, fontSize: 12, marginBottom: 12 }}>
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
                            <td className="mono" style={{ color: '#6c7f9e' }}>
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
            </>
          )}

          {tab === 'storefront' && (
            <div className="grid-12">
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
                            <button className="icon-btn primary" style={{ padding: '6px 12px', fontSize: 12 }} disabled={oos} onClick={() => adjustCart(p.sku_id, 1)}>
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
                  <div style={{ fontSize: 11.5, color: '#a5b4cf', marginBottom: 6, display: 'flex', alignItems: 'center', gap: 5 }}>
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

                <div style={{ borderTop: '1px solid #1e2c48', paddingTop: 12, marginBottom: 14 }}>
                  {cartItems.length ? cartItems.map((item) => {
                    const prod = products.find((p) => p.sku_id === item.sku_id);
                    return (
                      <div key={item.sku_id} style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', padding: '7px 0', borderBottom: '1px solid rgba(30,44,72,0.5)', fontSize: 12.5 }}>
                        <div>
                          <b>{prod?.product_name || item.sku_id}</b>
                          <div style={{ fontSize: 11, color: '#6c7f9e' }}>{item.quantity} × {money(prod?.list_price_inr)}</div>
                        </div>
                        <div className="qty-ctrl">
                          <button className="qty-btn" onClick={() => adjustCart(item.sku_id, -1)}>−</button>
                          <button className="qty-btn" onClick={() => adjustCart(item.sku_id, 1)}>+</button>
                        </div>
                      </div>
                    );
                  }) : (
                    <div className="empty-state">Add items to test nearest-store routing, ETA scoring, Kafka outbox & Spark streaming.</div>
                  )}
                </div>

                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 14 }}>
                  <span style={{ color: '#a5b4cf', fontSize: 13 }}>Estimated Total</span>
                  <b style={{ fontSize: 20, fontFamily: 'Plus Jakarta Sans' }}>{money(cartTotal)}</b>
                </div>

                <button className="icon-btn primary" style={{ width: '100%', justifyContent: 'center', padding: '12px 16px', fontSize: 13.5 }} disabled={!cartItems.length || placingOrder} onClick={placeOrder}>
                  {placingOrder ? 'Routing to Nearest Dark Store…' : 'Place Live Order'}
                </button>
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
