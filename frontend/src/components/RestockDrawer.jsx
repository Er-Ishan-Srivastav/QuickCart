/* QC_FONT_SCALE_V1 */
import React, { useState } from 'react';
import { X, ShieldAlert, CheckCircle2, PackagePlus } from 'lucide-react';

export function RestockInspectorDrawer({ item, onClose, onOpenRestockModal }) {
  if (!item) return null;
  const isLive = item.forecast_source === 'live';
  const coverageLabel = (item.coverage_status || (isLive ? 'live_complete' : 'incomplete_coverage')).replace(/_/g, ' ');

  return (
    <div className="overlay" onClick={onClose}>
      <div className="drawer" onClick={(e) => e.stopPropagation()}>
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
          <div>
            <div className="card-eyebrow">RESTOCK RECOMMENDATION INSPECTOR</div>
            <h2 className="card-title" style={{ fontSize: 18 }}>
              {item.store_id} / {item.sku_id}
            </h2>
          </div>
          <button className="icon-btn" onClick={onClose} aria-label="Close inspector">
            <X size={16} />
          </button>
        </div>

        <div className={`notice-box ${isLive ? 'ok' : ''}`}>
          <div style={{ display: 'flex', gap: 8, alignItems: 'flex-start' }}>
            {isLive ? <CheckCircle2 size={16} style={{ flexShrink: 0, marginTop: 2 }} /> : <ShieldAlert size={16} style={{ flexShrink: 0, marginTop: 2 }} />}
            <div>
              <b>{isLive ? 'Live 4-Hour Forecast (Human Review)' : 'Historical Fallback — Advisory Only'}</b>
              <div style={{ marginTop: 4 }}>
                Automated restock ordering is disabled (`automated_restock_allowed: false`). Review stock position and trigger a manual adjustment event if appropriate.
              </div>
            </div>
          </div>
        </div>

        <div className="kv-grid">
          <div className="kv-item"><span>Recommended Qty</span><b>+{item.recommended_restock_qty}</b></div>
          <div className="kv-item"><span>4h Forecast Units</span><b>{Number(item.predicted_units_4h || 0).toFixed(2)}</b></div>
          <div className="kv-item"><span>Available Stock</span><b>{item.available_stock}</b></div>
          <div className="kv-item"><span>Safety Stock</span><b>{item.safety_stock}</b></div>
          <div className="kv-item"><span>Historical Proxy 4h</span><b>{item.historical_proxy_units_4h ?? '—'}</b></div>
          <div className="kv-item"><span>Coverage Status</span><b style={{ textTransform: 'capitalize' }}>{coverageLabel}</b></div>
        </div>

        <div className="card" style={{ marginBottom: 0 }}>
          <div className="card-eyebrow">PROVENANCE & MODEL GOVERNANCE</div>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 8, marginTop: 10, fontSize: 14 }}>
            <div className="mini-stat"><span>Forecast Source</span><b>{item.forecast_source}</b></div>
            <div className="mini-stat"><span>Method</span><b>{item.forecast_method}</b></div>
            <div className="mini-stat"><span>Model Selection</span><b>{item.model_selection_method || 'recent4h_baseline'}</b></div>
            <div className="mini-stat"><span>ML Blend Weight</span><b>{(Number(item.ml_blend_weight || 0) * 100).toFixed(1)}%</b></div>
            <div className="mini-stat"><span>Coverage Elapsed</span><b>{Number(item.coverage_minutes || 0).toFixed(1)} / 240 min</b></div>
            <div className="mini-stat"><span>Generated At</span><b>{item.forecast_time ? new Date(item.forecast_time).toLocaleString() : '—'}</b></div>
          </div>
        </div>

        <button
          className="icon-btn primary"
          style={{ justifyContent: 'center', padding: '11px 14px' }}
          onClick={() => {
            onClose();
            onOpenRestockModal({
              store_id: item.store_id,
              sku_id: item.sku_id,
              quantity_delta: Math.max(1, Number(item.recommended_restock_qty || 10)),
              reason: 'advisory_restock_approved',
            });
          }}
        >
          <PackagePlus size={16} /> Queue Manual Restock Event (+{item.recommended_restock_qty} units)
        </button>
      </div>
    </div>
  );
}

export function StockAdjustModal({ initial, stores, onClose, onSubmit }) {
  const [storeId, setStoreId] = useState(initial?.store_id || stores[0]?.store_id || 'DS001');
  const [skuId, setSkuId] = useState(initial?.sku_id || 'SKU0001');
  const [delta, setDelta] = useState(String(initial?.quantity_delta ?? 15));
  const [reason, setReason] = useState(initial?.reason || 'manual_restock');
  const [busy, setBusy] = useState(false);

  const handleSave = async (e) => {
    e.preventDefault();
    setBusy(true);
    try {
      await onSubmit({
        store_id: storeId.trim(),
        sku_id: skuId.trim().toUpperCase(),
        quantity_delta: Number(delta),
        reason: reason.trim() || 'manual_restock',
      });
      onClose();
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="modal-overlay" onClick={onClose}>
      <div className="modal" onClick={(e) => e.stopPropagation()}>
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 14 }}>
          <div>
            <div className="card-eyebrow">KAFKA INVENTORY EVENT PRODUCER</div>
            <h2 className="card-title">Manual Stock Adjustment</h2>
          </div>
          <button className="icon-btn" onClick={onClose}><X size={15} /></button>
        </div>
        <p className="card-desc" style={{ marginBottom: 14 }}>
          Emits a real non-zero <span className="mono">inventory_event</span> via Redis Outbox → Kafka → Operational Consumer & PySpark 5m Windows.
        </p>
        <form onSubmit={handleSave}>
          <div className="form-group">
            <label>Dark Store</label>
            <select className="select" value={storeId} onChange={(e) => setStoreId(e.target.value)}>
              {stores.map((s) => (
                <option key={s.store_id} value={s.store_id}>
                  {s.store_id} — {s.store_name || s.zone || 'Dark Store'}
                </option>
              ))}
            </select>
          </div>
          <div className="form-group">
            <label>SKU ID</label>
            <input className="input" value={skuId} onChange={(e) => setSkuId(e.target.value)} placeholder="SKU0001" required />
          </div>
          <div className="form-group">
            <label>Quantity Delta (positive = restock, negative = shrinkage/write-off)</label>
            <input className="input" type="number" value={delta} onChange={(e) => setDelta(e.target.value)} required />
          </div>
          <div className="form-group">
            <label>Audit Reason</label>
            <select className="select" value={reason} onChange={(e) => setReason(e.target.value)}>
              <option value="manual_restock">manual_restock</option>
              <option value="advisory_restock_approved">advisory_restock_approved</option>
              <option value="cycle_count_adjustment">cycle_count_adjustment</option>
              <option value="damaged_writeoff">damaged_writeoff</option>
            </select>
          </div>
          <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 10, marginTop: 18 }}>
            <button type="button" className="icon-btn" onClick={onClose}>Cancel</button>
            <button type="submit" className="icon-btn primary" disabled={busy || Number(delta) === 0}>
              {busy ? 'Publishing…' : 'Emit Inventory Event'}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
