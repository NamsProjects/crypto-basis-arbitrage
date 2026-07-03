// Paper Trader — SSE client
let entryThreshold = 0.7;
let cfgDirty = {};
let lastData = null;

const $ = id => document.getElementById(id);

// ---------- SSE ----------
const es = new EventSource('/api/trader/stream');
let _fetchPending = false;
es.onmessage = e => {
  const msg = JSON.parse(e.data);
  if (msg.type === 'update' || msg.type === 'error') {
    if (!_fetchPending) {
      _fetchPending = true;
      setTimeout(() => { _fetchPending = false; fetchState(); }, 500);
    }
  }
  if (msg.type === 'countdown') {
    $('countdown').textContent = `next poll in ${msg.value}s`;
  }
};
es.onerror = () => {
  $('countdown').textContent = 'reconnecting...';
};

// ---------- fetch state ----------
let _fetchErrCount = 0;
async function fetchState() {
  try {
    const res = await fetch('/api/trader/state');
    const d = await res.json();
    lastData = d;
    _fetchErrCount = 0;
    render(d);
  } catch (e) {
    _fetchErrCount++;
    if (_fetchErrCount >= 3) showError('Failed to fetch state: ' + e);
  }
}

// ---------- render ----------
function render(d) {
  entryThreshold = d.entry_threshold;
  if (d.fee_cfg) updateFeeDisplay(d.fee_cfg);

  // Error bar
  const eb = $('error-bar');
  if (d.poll_error) {
    eb.textContent = 'Poll error: ' + d.poll_error;
    eb.style.display = 'block';
  } else {
    eb.style.display = 'none';
  }

  $('last-poll').textContent = d.last_poll || '—';
  const mkt = $('market-status');
  mkt.textContent = d.market_open ? 'Market: OPEN' : 'Market: CLOSED';
  mkt.className = d.market_open ? 'green' : 'red';

  // Portfolio
  const p = d.portfolio;
  $('p-capital').textContent = '$' + p.capital.toFixed(2);
  $('p-pnl').textContent = fmt(p.total_pnl, true, '$');
  $('p-pnl').className = 'value ' + signClass(p.total_pnl);
  $('p-ret').textContent = fmt(p.ret, true, '', '%');
  $('p-ret').className = 'value ' + signClass(p.ret);
  $('p-trades').textContent = p.trades;
  $('p-open').textContent = p.open || 'none';
  $('p-open').className = 'value ' + (p.open ? 'yellow' : '');
  $('p-pending').textContent = p.pending || 'none';
  $('p-pending').className = 'value ' + (p.pending ? 'blue' : '');

  // Open trade
  const os = $('open-section');
  if (d.open_trade) {
    os.style.display = 'block';
    const t = d.open_trade;
    $('open-tbody').innerHTML = `<tr>
      <td class="yellow">${t.asset}</td>
      <td>${t.contracts}</td>
      <td>${fmt4(t.spot_entry)}</td>
      <td>${fmt4(t.fut_entry)}</td>
      <td>${fmt4(t.spot_now)}</td>
      <td>${fmt4(t.fut_now)}</td>
      <td class="${signClass(t.unrealized)}">${t.unrealized != null ? fmt(t.unrealized, true, '$') : '—'}</td>
      <td class="${basisClass(t.entry_basis)}">${t.entry_basis != null ? t.entry_basis.toFixed(3) + '%' : '—'}</td>
      <td class="${basisClass(t.current_basis)}">${t.current_basis != null ? t.current_basis.toFixed(3) + '%' : '—'}</td>
      <td class="dim">${t.entry_time}</td>
    </tr>`;
  } else {
    os.style.display = 'none';
  }

  // Spreads + trade settings (unified table; rows built once so input focus/typing persists)
  const sb = $('spreads-tbody');
  const assets = Object.keys(d.spreads);
  if (sb.children.length === 0) {
    for (const asset of assets) {
      const cfg = d.trade_cfg[asset] || {};
      const tr = document.createElement('tr');
      tr.dataset.asset = asset;
      tr.innerHTML = `
        <td>${asset}</td>
        <td data-f="spot_ask"></td>
        <td data-f="spot_bid"></td>
        <td data-f="fut_bid"></td>
        <td data-f="fut_ask"></td>
        <td data-f="entry_basis"></td>
        <td data-f="live_basis"></td>
        <td data-f="status"></td>
        <td class="dim" style="font-size:11px" data-f="contract"></td>
        <td><input class="cfg-input" data-asset="${asset}" data-key="entry" value="${cfg.entry ?? ''}"></td>
        <td><input class="cfg-input" data-asset="${asset}" data-key="exit"  value="${cfg.exit  ?? ''}"></td>
        <td><input class="cfg-input" data-asset="${asset}" data-key="cycle_high" value="${cfg.cycle_high ?? ''}"></td>
        <td><input class="cfg-input" data-asset="${asset}" data-key="cycle_low"  value="${cfg.cycle_low  ?? ''}"></td>`;
      sb.appendChild(tr);
    }
    sb.querySelectorAll('.cfg-input').forEach(inp => {
      inp.addEventListener('change', onCfgChange);
      inp.addEventListener('keydown', e => { if (e.key === 'Enter') inp.blur(); });
    });
  }

  for (const asset of assets) {
    const s = d.spreads[asset];
    const tr = sb.querySelector(`tr[data-asset="${asset}"]`);
    if (!tr) continue;
    const assetThreshold = d.trade_cfg[asset]?.entry ?? entryThreshold;
    tr.classList.toggle('signal-row', !s.error && s.live && s.entry_basis >= assetThreshold);

    const spotAskTd = tr.querySelector('[data-f="spot_ask"]');
    if (s.error) {
      spotAskTd.textContent = 'ERR';
      spotAskTd.className = 'red';
      ['spot_bid', 'fut_bid', 'fut_ask', 'entry_basis', 'live_basis', 'status', 'contract'].forEach(f => {
        const td = tr.querySelector(`[data-f="${f}"]`);
        td.textContent = '';
        td.className = f === 'contract' ? 'dim' : '';
      });
    } else {
      spotAskTd.textContent = s.spot_ask.toFixed(4);
      spotAskTd.className = '';
      tr.querySelector('[data-f="spot_bid"]').textContent = s.spot_bid.toFixed(4);
      tr.querySelector('[data-f="fut_bid"]').textContent = s.fut_bid.toFixed(4);
      tr.querySelector('[data-f="fut_ask"]').textContent = s.fut_ask.toFixed(4);
      const ebTd = tr.querySelector('[data-f="entry_basis"]');
      ebTd.textContent = s.entry_basis.toFixed(3) + '%';
      ebTd.className = basisClass(s.entry_basis, assetThreshold);
      const lbTd = tr.querySelector('[data-f="live_basis"]');
      lbTd.textContent = s.live_basis.toFixed(3) + '%';
      lbTd.className = basisClass(s.live_basis, assetThreshold);
      const statusTd = tr.querySelector('[data-f="status"]');
      statusTd.textContent = s.live ? 'OPEN' : 'closed';
      statusTd.className = s.live ? 'green' : 'dim';
      tr.querySelector('[data-f="contract"]').textContent = s.contract || '';
    }

    // Update config inputs only if not focused, so typing isn't clobbered mid-edit
    ['entry', 'exit', 'cycle_high', 'cycle_low'].forEach(key => {
      const inp = tr.querySelector(`input[data-key="${key}"]`);
      if (inp && document.activeElement !== inp) {
        const val = (d.trade_cfg[asset] || {})[key];
        inp.value = val != null ? val : '';
      }
    });
  }

  // Peak + 7-day basis history (merged table)
  renderPeaks(d);

  // Distribution histogram
  renderDist(d);

  // Closed trades
  const closed = d.closed || [];
  $('no-trades').style.display = closed.length ? 'none' : 'block';
  const ctb = $('closed-tbody');
  ctb.innerHTML = '';
  closed.forEach((t, i) => {
    const pnlCls = t.pnl_usd >= 0 ? 'green' : 'red';
    ctb.innerHTML += `<tr>
      <td class="dim">${i+1}</td>
      <td>${t.asset}</td>
      <td class="dim">${(t.entry_ts||'').slice(0,19).replace('T',' ')}</td>
      <td class="${basisClass(t.entry_basis)}">${t.entry_basis?.toFixed(3)}%</td>
      <td class="${basisClass(t.exit_basis)}">${t.exit_basis?.toFixed(3)}%</td>
      <td class="${basisClass(t.net_profit)}">${t.net_profit?.toFixed(3)}%</td>
      <td class="${pnlCls}">${fmt(t.pnl_usd, true, '$')}</td>
      <td class="dim">${t.days_held?.toFixed(2)}d</td>
      <td class="dim">${t.exit_reason || ''}</td>
    </tr>`;
  });
}

// ---------- fees ----------
function initFeeInputs() {
  document.querySelectorAll('.fee-input').forEach(inp => {
    inp.addEventListener('change', onFeeChange);
    inp.addEventListener('keydown', e => { if (e.key === 'Enter') inp.blur(); });
  });
}

function updateFeeDisplay(feeCfg) {
  const keys = ['fut_maker', 'fut_taker', 'spot_maker', 'spot_taker'];
  for (const k of keys) {
    const el = document.querySelector(`.fee-input[data-key="${k}"]`);
    if (el && document.activeElement !== el) el.value = (feeCfg[k] ?? 0).toFixed(2);
  }
  const total = keys.reduce((s, k) => s + (feeCfg[k] ?? 0), 0);
  $('fee-total').textContent = total.toFixed(4) + '%';
}

async function onFeeChange() {
  const payload = {};
  document.querySelectorAll('.fee-input').forEach(inp => {
    const v = parseFloat(inp.value);
    if (!isNaN(v)) payload[inp.dataset.key] = v;
  });
  try {
    const res = await fetch('/api/trader/fees', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const d = await res.json();
    if (d.fees) updateFeeDisplay(d.fees);
  } catch (e) { showError('Fee save failed: ' + e); }
}

// ---------- config save ----------
function onCfgChange(e) {
  const inp = e.target;
  const asset = inp.dataset.asset, key = inp.dataset.key;
  const val = parseFloat(inp.value);
  if (isNaN(val)) return;
  if (!cfgDirty[asset]) cfgDirty[asset] = {};
  cfgDirty[asset][key] = val;
  saveCfg();
}

async function saveCfg() {
  if (!Object.keys(cfgDirty).length) return;
  const payload = { ...cfgDirty };
  cfgDirty = {};
  try {
    await fetch('/api/trader/config', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
  } catch (e) { showError('Config save failed: ' + e); }
}

// ---------- helpers ----------
function fmt(v, signed, prefix='', suffix='') {
  if (v == null) return '—';
  const sign = signed ? (v >= 0 ? '+' : '-') : '';
  return sign + prefix + Math.abs(v).toFixed(2) + suffix;
}
function fmt4(v) { return v != null ? v.toFixed(4) : '—'; }
function signClass(v) { return v > 0 ? 'green' : v < 0 ? 'red' : ''; }
// reverse=true mirrors the scale across the threshold: used on the sell/exit
// side, where a trade exits once basis <= threshold, so low is good and high is bad.
function basisClass(v, threshold, reverse) {
  if (v == null) return '';
  const t = threshold ?? entryThreshold;
  const x = reverse ? 2 * t - v : v;
  if (x >= t) return 'green';
  if (x >= t * 0.75) return 'yellow';
  if (x < 0) return 'red';
  return '';
}
function showError(msg) {
  const eb = $('error-bar');
  eb.textContent = msg;
  eb.style.display = 'block';
}

// ---------- peak + 7-day basis history ----------
// 'entry' = buy spread (buy spot ask / short futures bid, locked in if entering now)
// 'exit'  = sell spread (sell spot bid / buy back futures ask, locked in if exiting now)
let _peaksSide = 'entry';
function setPeaksSide(side) {
  _peaksSide = side;
  if (lastData) renderPeaks(lastData);
}

function renderPeaks(d) {
  const assets = Object.keys(d.spreads);

  const sideTabsHtml = ['entry', 'exit'].map(side => {
    const label = side === 'entry' ? 'BUY SPREAD' : 'SELL SPREAD';
    const cls = 'dist-tab' + (_peaksSide === side ? ' active' : '');
    return `<span class="${cls}" onclick="event.stopPropagation();setPeaksSide('${side}')">${label}</span>`;
  }).join('&nbsp;/&nbsp;');
  const sideTabsEl = $('peaks-side-tabs');
  if (sideTabsEl) sideTabsEl.innerHTML = sideTabsHtml;

  const allDates = [...new Set(
    assets.flatMap(a => (d.peaks[a]?.[_peaksSide]?.daily_history || []).map(e => e.date))
  )].sort();
  const recentDates = allDates.slice(-7);

  const theadRow = $('peaks-thead-row');
  theadRow.innerHTML = '<th>Asset</th><th>Daily Peak</th><th>All-time Peak</th><th>Oscillation Cycles</th>' +
    recentDates.map(dt => `<th class="dim" style="font-size:11px;text-align:center">${dt.slice(5)}</th>`).join('');

  const pb = $('peaks-tbody');
  pb.innerHTML = '';
  const colCount = 4 + recentDates.length;
  for (const asset of assets) {
    const pk = d.peaks[asset]?.[_peaksSide];
    if (!pk) { pb.innerHTML += `<tr><td>${asset}</td><td colspan="${colCount - 1}" class="dim">—</td></tr>`; continue; }

    const history = pk.daily_history || [];
    const byDate = Object.fromEntries(history.map(e => [e.date, e]));
    let weekHigh = null, weekLow = null;
    for (const e of history) {
      if (weekHigh == null || e.high > weekHigh) weekHigh = e.high;
      if (weekLow == null || Math.abs(e.low) < Math.abs(weekLow)) weekLow = e.low;
    }

    const cfg = d.trade_cfg[asset] || {};
    const cyHigh = cfg.cycle_high != null ? cfg.cycle_high.toFixed(2)+'%' : '—';
    const cyLow  = cfg.cycle_low  != null ? cfg.cycle_low.toFixed(2)+'%'  : '—';
    const cyCount = d.peaks[asset]?.cycle_count || 0;
    const cyLabel = cfg.cycle_high != null
      ? `<span class="green">${cyCount}</span> <span class="dim">(H≥${cyHigh}→L≤${cyLow})</span>`
      : '<span class="dim">—</span>';

    const isExit = _peaksSide === 'exit';
    const sideThreshold = isExit ? (cfg.exit ?? entryThreshold) : entryThreshold;
    const dayCells = recentDates.map(dt => {
      const e = byDate[dt];
      if (!e) return '<td class="dim">—</td>';
      const hc = `<span class="dim" style="display:inline-block;min-width:7ch;text-align:left;padding-left:2px">${e.high_count > 1 ? 'x' + e.high_count : ''}</span>`;
      const lc = `<span class="dim" style="display:inline-block;min-width:7ch;text-align:left;padding-left:2px">${e.low_count > 1 ? 'x' + e.low_count : ''}</span>`;
      const hCls = basisClass(e.high, sideThreshold, isExit) + (e.high === weekHigh ? ' week-hi' : '');
      const lCls = basisClass(e.low,  sideThreshold, isExit) + (e.low  === weekLow  ? ' week-lo' : '');
      return `<td style="font-size:11px;white-space:nowrap;text-align:center;padding-left:12px;padding-right:12px">
        <span class="${hCls}">H:${e.high.toFixed(2)}%</span>${hc}
        <span class="dim" style="padding:0 6px">/</span>
        <span class="${lCls}">L:${e.low.toFixed(2)}%</span>${lc}
      </td>`;
    }).join('');

    pb.innerHTML += `<tr>
      <td>${asset}</td>
      <td class="${basisClass(pk.daily_peak, sideThreshold, isExit)}">${pk.daily_peak != null ? pk.daily_peak.toFixed(3)+'%' : '—'}</td>
      <td class="${basisClass(pk.peak_basis, sideThreshold, isExit)}">${pk.peak_basis != null ? pk.peak_basis.toFixed(3)+'%' : '—'}</td>
      <td style="font-size:11px">${cyLabel}</td>
      ${dayCells}
    </tr>`;
  }
}

// ---------- distribution histogram ----------
// null = default to the most recent day present in the data ("today");
// otherwise a specific 'YYYY-MM-DD' date, or 'rolling' for the 7-day merge.
let _distTab = null;
function setDistTab(tab) {
  _distTab = tab;
  if (lastData) renderDist(lastData);
}

// 'entry' = buy spread (buy spot ask / short futures bid), 'exit' = sell spread (sell spot bid / buy back futures ask)
let _distSide = 'entry';
function setDistSide(side) {
  _distSide = side;
  if (lastData) renderDist(lastData);
}

// Buckets are stored server-side at 0.005% granularity; these are display-only
// re-bucketings (coarser groupings merge adjacent stored buckets client-side).
const DIST_STEPS = [0.005, 0.01, 0.02, 0.05, 0.1];
let _distStep = 0.005;
function setDistStep(step) {
  _distStep = parseFloat(step);
  if (lastData) renderDist(lastData);
}
function stepDecimals(step) {
  if (step < 0.01) return 3;
  if (step < 1)    return 2;
  return 0;
}
function rebucket(counts, step) {
  if (step <= 0.005) return counts;
  const decimals = stepDecimals(step);
  const out = {};
  for (const [k, v] of Object.entries(counts)) {
    const key = (Math.round(parseFloat(k) / step) * step).toFixed(decimals);
    out[key] = (out[key] || 0) + v;
  }
  return out;
}

function renderDist(d) {
  const assets = Object.keys(d.spreads);

  // Buy/sell side toggle
  const sideTabsHtml = ['entry', 'exit'].map(side => {
    const label = side === 'entry' ? 'BUY SPREAD' : 'SELL SPREAD';
    const cls = 'dist-tab' + (_distSide === side ? ' active' : '');
    return `<span class="${cls}" onclick="event.stopPropagation();setDistSide('${side}')">${label}</span>`;
  }).join('&nbsp;/&nbsp;');
  const sideTabsEl = $('dist-side-tabs');
  if (sideTabsEl) sideTabsEl.innerHTML = sideTabsHtml;

  // Union of dates actually present in the data (server-assigned, UTC), last 7
  const allDates = [...new Set(
    assets.flatMap(a => (d.peaks[a]?.[_distSide]?.dist_history || []).map(e => e.date))
  )].sort();
  const recentDates = allDates.slice(-7);
  const mostRecent = recentDates[recentDates.length - 1];
  const activeTab = _distTab === null ? mostRecent : _distTab;

  // Build the day tabs: TODAY, YESTERDAY, then MM-DD for older days, plus a rolling merge
  let tabsHtml = '';
  [...recentDates].reverse().forEach((dt, i) => {
    const label = i === 0 ? 'TODAY' : i === 1 ? 'YESTERDAY' : dt.slice(5);
    const cls = 'dist-tab' + (activeTab === dt ? ' active' : '');
    tabsHtml += `<span class="${cls}" onclick="event.stopPropagation();setDistTab('${dt}')">${label}</span>&nbsp;/&nbsp;`;
  });
  tabsHtml += `<span class="dist-tab${activeTab === 'rolling' ? ' active' : ''}" onclick="event.stopPropagation();setDistTab('rolling')">7-DAY ROLLING</span>`;
  const tabsEl = $('dist-tabs');
  if (tabsEl) tabsEl.innerHTML = tabsHtml;

  // Build the bucket-size tabs
  const stepsHtml = DIST_STEPS.map(step => {
    const cls = 'dist-tab' + (_distStep === step ? ' active' : '');
    return `<span class="${cls}" onclick="event.stopPropagation();setDistStep(${step})">${step}%</span>`;
  }).join('&nbsp;/&nbsp;');
  const stepsEl = $('dist-steps');
  if (stepsEl) stepsEl.innerHTML = stepsHtml;

  // Merge buckets across all assets for chosen scope, keyed by asset
  const perAsset = {};
  for (const asset of assets) {
    const dh = d.peaks[asset]?.[_distSide]?.dist_history || [];
    const merged = {};
    for (const entry of dh) {
      if (activeTab !== 'rolling' && entry.date !== activeTab) continue;
      for (const [k, v] of Object.entries(entry.buckets)) {
        merged[k] = (merged[k] || 0) + v;
      }
    }
    perAsset[asset] = rebucket(merged, _distStep);
  }

  // Collect all bucket keys across all assets, sorted numerically
  const allKeys = [...new Set(assets.flatMap(a => Object.keys(perAsset[a])))].sort((a, b) => parseFloat(a) - parseFloat(b));
  if (allKeys.length === 0) {
    $('dist-grid').innerHTML = '<span class="dim">No data yet.</span>';
    return;
  }

  // Max count across all assets+buckets for scaling
  const globalMax = Math.max(...assets.flatMap(a => Object.values(perAsset[a])));

  let html = '<table id="dist-table"><thead><tr><th>Basis</th>';
  for (const asset of assets) html += `<th>${asset}</th>`;
  html += '</tr></thead><tbody>';

  for (const key of allKeys) {
    const bv = parseFloat(key);
    html += `<tr><td class="dim" style="font-size:11px;white-space:nowrap">${key}%</td>`;
    for (const asset of assets) {
      const count = perAsset[asset][key] || 0;
      const pct   = globalMax > 0 ? (count / globalMax * 100).toFixed(1) : 0;
      const cls   = basisClass(bv);
      html += `<td style="padding:1px 4px;min-width:60px">
        <div style="display:flex;align-items:center;gap:4px">
          <div style="height:8px;width:${pct}%;min-width:${count>0?'2px':'0'};background:currentColor" class="${cls || 'dim'}"></div>
          ${count > 0 ? `<span class="dim" style="font-size:10px">${count}</span>` : ''}
        </div>
      </td>`;
    }
    html += '</tr>';
  }
  html += '</tbody></table>';
  $('dist-grid').innerHTML = html;
}

// ---------- basis oscillator ----------
const OSC_COLORS = ['#00c878', '#4da6ff', '#f5c842', '#ff4d4d', '#c084fc', '#fb923c'];
let _oscChart = null;
let _oscSide = 'exit';

function setOscSide(side) {
  if (side === _oscSide) return;
  _oscSide = side;
  _oscLastFetch = 0;
  fetchOscData();
}

async function fetchOscData() {
  try {
    const res = await fetch(`/api/trader/basis_history?side=${_oscSide}`);
    const data = await res.json();
    renderOsc(data);
  } catch {}
}

function renderOsc(data) {
  const sideTabsHtml = ['entry', 'exit'].map(side => {
    const label = side === 'entry' ? 'BUY SPREAD' : 'SELL SPREAD';
    const cls = 'dist-tab' + (_oscSide === side ? ' active' : '');
    return `<span class="${cls}" onclick="event.stopPropagation();setOscSide('${side}')">${label}</span>`;
  }).join('&nbsp;/&nbsp;');
  const sideTabsEl = $('osc-side-tabs');
  if (sideTabsEl) sideTabsEl.innerHTML = sideTabsHtml;

  const assets = Object.keys(data).filter(a => data[a].length > 0);
  const placeholder = $('osc-placeholder');

  if (!assets.length) {
    if (placeholder) placeholder.style.display = 'block';
    return;
  }
  if (placeholder) placeholder.style.display = 'none';

  const datasets = assets.map((asset, i) => ({
    label: asset,
    data: data[asset].map(([ts, v]) => ({ x: ts, y: v })),
    borderColor: OSC_COLORS[i % OSC_COLORS.length],
    backgroundColor: 'transparent',
    borderWidth: 1.5,
    pointRadius: 0,
    pointHoverRadius: 3,
    tension: 0,
  }));

  // Show window size in title meta
  const allPts = assets.flatMap(a => data[a]);
  if (allPts.length) {
    const minTs = Math.min(...allPts.map(([ts]) => ts));
    const maxTs = Math.max(...allPts.map(([ts]) => ts));
    const mins = Math.round((maxTs - minTs) / 60000);
    const meta = $('osc-meta');
    if (meta) meta.textContent = `last ${mins}m · ${allPts.length / assets.length | 0} pts/asset`;
  }

  const grid = '#242424';
  const tick = '#707070';

  if (_oscChart) {
    // Chart.js tracks legend-toggled visibility on internal per-dataset meta objects matched
    // by object identity, not on dataset.hidden. Since we build brand-new dataset objects every
    // refresh, that meta never matches and hidden series would reappear on the next poll.
    // Capture visibility by label first, then reapply via setDatasetVisibility after swapping.
    const prevHidden = new Map(
      _oscChart.data.datasets.map((ds, i) => [ds.label, _oscChart.getDatasetMeta(i).hidden])
    );
    _oscChart.data.datasets = datasets;
    datasets.forEach((ds, i) => {
      if (prevHidden.get(ds.label)) _oscChart.setDatasetVisibility(i, false);
    });
    _oscChart.update('none');
    return;
  }

  _oscChart = new Chart($('osc-chart'), {
    type: 'line',
    data: { datasets },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: false,
      interaction: { mode: 'index', intersect: false },
      scales: {
        x: {
          type: 'time',
          time: { tooltipFormat: 'HH:mm:ss', displayFormats: { minute: 'HH:mm', second: 'HH:mm:ss' } },
          grid: { color: grid },
          ticks: { color: tick, maxTicksLimit: 8, font: { family: 'Consolas,monospace', size: 10 } },
        },
        y: {
          grid: { color: grid },
          ticks: {
            color: tick,
            font: { family: 'Consolas,monospace', size: 10 },
            callback: v => (v > 0 ? '+' : '') + v.toFixed(3) + '%',
          },
        },
      },
      plugins: {
        legend: {
          labels: { color: tick, font: { family: 'Consolas,monospace', size: 10 }, boxWidth: 12 },
        },
        tooltip: {
          backgroundColor: '#1a1a1a',
          borderColor: '#242424', borderWidth: 1,
          titleColor: '#e0e0e0', bodyColor: '#e0e0e0',
          titleFont: { family: 'Consolas,monospace', size: 11 },
          bodyFont:  { family: 'Consolas,monospace', size: 11 },
          callbacks: {
            label: ctx => ` ${ctx.dataset.label}: ${ctx.parsed.y > 0 ? '+' : ''}${ctx.parsed.y.toFixed(4)}%`,
          },
        },
      },
    },
  });
}

// Fetch oscillator data after each state update, throttled to at most every 10s
let _oscLastFetch = 0;
const _origFetchState = fetchState;
fetchState = async function () {
  await _origFetchState();
  const now = Date.now();
  if (now - _oscLastFetch >= 10000) {
    _oscLastFetch = now;
    fetchOscData();
  }
};

// ---------- collapsible sections ----------
(function initCollapsibleSections() {
  document.querySelectorAll('.collapsible[data-collapse-key]').forEach(section => {
    const key = section.dataset.collapseKey;
    const title = section.querySelector('.collapse-toggle');
    if (!title) return;
    if (localStorage.getItem(`collapse:${key}`) === '1') {
      section.classList.add('collapsed');
    }
    title.addEventListener('click', e => {
      if (e.target.closest('#dist-tabs') || e.target.closest('#dist-steps') ||
          e.target.closest('#dist-side-tabs') || e.target.closest('#peaks-side-tabs') ||
          e.target.closest('#osc-side-tabs')) return;
      const collapsed = section.classList.toggle('collapsed');
      localStorage.setItem(`collapse:${key}`, collapsed ? '1' : '0');
      if (!collapsed && key === 'osc' && _oscChart) _oscChart.resize();
    });
  });
})();

// Initial load
initFeeInputs();
fetchState();
