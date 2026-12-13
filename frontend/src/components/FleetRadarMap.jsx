import React, { useEffect, useMemo, useRef, useState } from 'react';
import L from 'leaflet';
import 'leaflet/dist/leaflet.css';

const DARK_TILES = 'https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png';

export default function FleetRadarMap({
  stores = [],
  riders = [],
  orders = [],
  inventoryHealth = [],
  climate = {},
}) {
  const containerRef = useRef(null);
  const mapRef = useRef(null);
  const layersRef = useRef(null);
  const fittedRef = useRef(false);

  const [showStores, setShowStores] = useState(true);
  const [showAssigned, setShowAssigned] = useState(true);
  const [showRoutes, setShowRoutes] = useState(true);
  const [showAvailable, setShowAvailable] = useState(true);

  const coverageMap = useMemo(() => {
    const m = {};
    (inventoryHealth || []).forEach((h) => {
      if (h?.store_id) m[h.store_id] = h;
    });
    return m;
  }, [inventoryHealth]);

  const storeById = useMemo(() => {
    const m = {};
    (stores || []).forEach((s) => {
      if (s?.store_id) m[s.store_id] = s;
    });
    return m;
  }, [stores]);

  const cleanRiders = useMemo(
    () => (riders || []).filter((r) => !String(r.rider_id || '').startsWith('LOAD-RIDER-')),
    [riders],
  );

  const assignedRiders = useMemo(
    () => cleanRiders.filter((r) => r.status === 'assigned'),
    [cleanRiders],
  );

  const availableRiders = useMemo(
    () => cleanRiders.filter((r) => r.status !== 'assigned'),
    [cleanRiders],
  );

  const activeDeliveries = useMemo(
    () =>
      (orders || []).filter(
        (o) =>
          o?.customer_lat != null &&
          o?.customer_lon != null &&
          o?.selected_store_id &&
          !['delivered', 'cancelled'].includes(o.status),
      ),
    [orders],
  );

  // Initialize Leaflet map once
  useEffect(() => {
    if (!containerRef.current || mapRef.current) return;

    const map = L.map(containerRef.current, {
      center: [19.075, 73.025],
      zoom: 11,
      zoomControl: true,
      preferCanvas: true,
    });

    L.tileLayer(DARK_TILES, {
      attribution: '&copy; OpenStreetMap &copy; CARTO',
      subdomains: 'abcd',
      maxZoom: 18,
    }).addTo(map);

    layersRef.current = {
      available: L.layerGroup().addTo(map),
      routes: L.layerGroup().addTo(map),
      stores: L.layerGroup().addTo(map),
      customers: L.layerGroup().addTo(map),
      assigned: L.layerGroup().addTo(map),
    };

    mapRef.current = map;
    setTimeout(() => map.invalidateSize(), 150);

    return () => {
      map.remove();
      mapRef.current = null;
      layersRef.current = null;
      fittedRef.current = false;
    };
  }, []);

  // Re-render markers & delivery routes when live telemetry updates
  useEffect(() => {
    const map = mapRef.current;
    const grp = layersRef.current;
    if (!map || !grp) return;

    grp.available.clearLayers();
    grp.routes.clearLayers();
    grp.stores.clearLayers();
    grp.customers.clearLayers();
    grp.assigned.clearLayers();

    const boundsPts = [];

    // 1. Bottom Layer: Available Fleet Riders (subtle cyan circles so they never obscure stores/deliveries)
    if (showAvailable) {
      availableRiders.slice(0, 150).forEach((r) => {
        const lat = parseFloat(r.lat);
        const lon = parseFloat(r.lon);
        if (!Number.isFinite(lat) || !Number.isFinite(lon)) return;
        L.circleMarker([lat, lon], {
          radius: 4.5,
          color: '#34d399',
          weight: 1.2,
          fillColor: '#10b981',
          fillOpacity: 0.55,
        })
          .bindPopup(
            `<div class="qc-map-pop"><strong>${r.rider_id}</strong><br/>Status: <span style="color:#6ee7b7">Available</span><br/>Speed: ${r.speed_kmph || 0} km/h</div>`,
          )
          .addTo(grp.available);
      });
    }

    // 2. Active Order Routes (Store -> Assigned Rider -> Customer Drop Pin)
    const riderById = {};
    cleanRiders.forEach((r) => {
      if (r.rider_id) riderById[r.rider_id] = r;
    });

    if (showRoutes) {
      activeDeliveries.slice(0, 25).forEach((o) => {
        const st = storeById[o.selected_store_id];
        const clat = parseFloat(o.customer_lat);
        const clon = parseFloat(o.customer_lon);
        if (!st || !Number.isFinite(clat) || !Number.isFinite(clon)) return;
        const slat = parseFloat(st.latitude);
        const slon = parseFloat(st.longitude);
        if (!Number.isFinite(slat) || !Number.isFinite(slon)) return;

        const rid = o.assigned_rider_id && riderById[o.assigned_rider_id];
        const pts = [[slat, slon]];
        if (rid && Number.isFinite(parseFloat(rid.lat)) && Number.isFinite(parseFloat(rid.lon))) {
          pts.push([parseFloat(rid.lat), parseFloat(rid.lon)]);
        }
        pts.push([clat, clon]);

        const isOut = o.status === 'out_for_delivery' || o.status === 'rider_assigned';
        L.polyline(pts, {
          color: isOut ? '#f59e0b' : '#818cf8',
          weight: isOut ? 2.6 : 1.8,
          opacity: isOut ? 0.85 : 0.45,
          dashArray: '6 7',
        }).addTo(grp.routes);

        const custIcon = L.divIcon({
          className: 'qc-pin-wrap',
          html: `<div class="qc-pin-customer" title="${o.order_id}"></div>`,
          iconSize: [14, 14],
          iconAnchor: [7, 7],
        });
        L.marker([clat, clon], { icon: custIcon, zIndexOffset: 700 })
          .bindPopup(
            `<div class="qc-map-pop"><strong>Order ${o.order_id}</strong><br/>Stage: <span style="color:#c7d2fe">${o.status}</span><br/>Store: ${o.selected_store_id} · ETA: ${o.predicted_delivery_minutes ?? '--'}m<br/>Rider: ${o.assigned_rider_id || 'Assigning…'}</div>`,
          )
          .addTo(grp.customers);
      });
    }

    // 3. Dark Stores (20 distinct hub badges with store ID labels, always above available fleet)
    if (showStores) {
      stores.forEach((s) => {
        const lat = parseFloat(s.latitude);
        const lon = parseFloat(s.longitude);
        if (!Number.isFinite(lat) || !Number.isFinite(lon)) return;
        boundsPts.push([lat, lon]);
        const cov = coverageMap[s.store_id];
        const pct = cov ? `${cov.stock_coverage_pct}%` : 'Live';
        const low = cov ? cov.low_stock_skus : 0;

        const storeIcon = L.divIcon({
          className: 'qc-pin-wrap',
          html: `<div class="qc-pin-store"><span>${s.store_id}</span></div>`,
          iconSize: [48, 22],
          iconAnchor: [24, 11],
        });
        L.marker([lat, lon], { icon: storeIcon, zIndexOffset: 800 })
          .bindPopup(
            `<div class="qc-map-pop"><strong>${s.store_id} · ${s.store_name || s.zone || 'Dark Store'}</strong><br/>Coverage: <span style="color:#6ee7b7">${pct}</span><br/>Low-stock SKUs: ${low}<br/>Coords: ${lat.toFixed(4)}, ${lon.toFixed(4)}</div>`,
          )
          .addTo(grp.stores);
      });
    }

    // 4. Topmost Layer: Assigned Riders (pulsing amber markers)
    if (showAssigned) {
      assignedRiders.forEach((r) => {
        const lat = parseFloat(r.lat);
        const lon = parseFloat(r.lon);
        if (!Number.isFinite(lat) || !Number.isFinite(lon)) return;
        const riderIcon = L.divIcon({
          className: 'qc-pin-wrap',
          html: `<div class="qc-pin-assigned"><span>🛵</span></div>`,
          iconSize: [28, 28],
          iconAnchor: [14, 14],
        });
        L.marker([lat, lon], { icon: riderIcon, zIndexOffset: 1000 })
          .bindPopup(
            `<div class="qc-map-pop"><strong>${r.rider_id} (DISPATCHED)</strong><br/>Order: <span style="color:#fcd34d">${r.assigned_order_id || 'Active'}</span><br/>Speed: ${r.speed_kmph || 0} km/h</div>`,
          )
          .addTo(grp.assigned);
      });
    }

    if (!fittedRef.current && boundsPts.length >= 2) {
      map.fitBounds(boundsPts, { padding: [36, 36], maxZoom: 12 });
      fittedRef.current = true;
    }
  }, [
    stores,
    cleanRiders,
    availableRiders,
    assignedRiders,
    activeDeliveries,
    coverageMap,
    storeById,
    showStores,
    showAssigned,
    showRoutes,
    showAvailable,
  ]);

  const resetView = () => {
    const map = mapRef.current;
    if (!map) return;
    const pts = stores
      .map((s) => [parseFloat(s.latitude), parseFloat(s.longitude)])
      .filter(([a, b]) => Number.isFinite(a) && Number.isFinite(b));
    if (pts.length >= 2) {
      map.fitBounds(pts, { padding: [36, 36], maxZoom: 12 });
    } else {
      map.setView([19.075, 73.025], 11);
    }
  };

  const isRaining = Number(climate?.rainfall_mm || 0) >= 12;

  return (
    <div className="card qc-radar-panel">
      <div className="qc-radar-head">
        <div>
          <div className="eyebrow">INTERACTIVE GEOSPATIAL FLEET MAP · NAVI MUMBAI &amp; MMR</div>
          <div className="panel-title" style={{ marginTop: 2 }}>
            Live Dark Stores, Active Delivery Routes &amp; Rider Telemetry
          </div>
        </div>

        <div className="qc-radar-toggles">
          <button
            type="button"
            className={`qc-layer-chip store ${showStores ? 'on' : ''}`}
            onClick={() => setShowStores((v) => !v)}
          >
            <span className="dot" /> Dark Stores ({stores.length})
          </button>
          <button
            type="button"
            className={`qc-layer-chip assigned ${showAssigned ? 'on' : ''}`}
            onClick={() => setShowAssigned((v) => !v)}
          >
            <span className="dot" /> Assigned Riders ({assignedRiders.length})
          </button>
          <button
            type="button"
            className={`qc-layer-chip route ${showRoutes ? 'on' : ''}`}
            onClick={() => setShowRoutes((v) => !v)}
          >
            <span className="dot" /> Active Routes ({activeDeliveries.length})
          </button>
          <button
            type="button"
            className={`qc-layer-chip avail ${showAvailable ? 'on' : ''}`}
            onClick={() => setShowAvailable((v) => !v)}
          >
            <span className="dot" /> Available Fleet ({availableRiders.length})
          </button>
          <button type="button" className="qc-layer-chip reset on" onClick={resetView}>
            Re-center Map
          </button>
        </div>
      </div>

      <div className={`qc-leaflet-stage ${isRaining ? 'raining' : ''}`}>
        <div ref={containerRef} className="qc-leaflet-canvas" />
        {isRaining && (
          <div className="qc-map-weather-badge">
            🌧️ Live Monsoon Overlay · {climate.rainfall_mm} mm/hr
          </div>
        )}
      </div>
    </div>
  );
}
