(function () {
    'use strict';

    var API = '/dashboard/api/analysis';
    var ERROR_API = API + '/errors';
    var METRICS_API = '/dashboard/api/metrics';
    var PAGE_SIZE = 20;
    var ANOMALY_THRESHOLDS = { errorRateCritical: 5, p95Critical: 10000, errorRateIncreaseWarning: 100, requestsDecreaseWarning: 50, p95IncreaseWarning: 50 };
    var state = { page: 1, trendMode: 'requests', errorSource: 'db', seq: 0, chart: null, last: null, previous: null, anomalyDismissed: false, errorWarnings: [] };
    var $ = function (id) { return document.getElementById(id); };
    var esc = function (v) { return String(v === null || v === undefined ? '' : v).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); };
    var num = function (v) { var n = Number(v); return isFinite(n) ? n : 0; };
    var full = function (v) { return num(v).toLocaleString(); };
    function fmtMs(v) { var n = num(v); return n >= 1000 ? (n / 1000).toFixed(2) + 's' : Math.round(n) + 'ms'; }
    function pct(v) { return num(v).toFixed(1) + '%'; }
    function compact(v) {
        var n = num(v), abs = Math.abs(n), unit = 0, suffix = '';
        // 阈值留出四舍五入余量（999950 显示 1M 而非 1000K）
        if (abs >= 999950000) { unit = 1e9; suffix = 'B'; }
        else if (abs >= 999950) { unit = 1e6; suffix = 'M'; }
        else if (abs >= 999.95) { unit = 1e3; suffix = 'K'; }
        if (!unit) return full(n);
        return (n / unit).toFixed(1).replace(/\.0$/, '') + suffix;
    }
    function localToMs(value) { var t = value ? new Date(value).getTime() : NaN; return isFinite(t) ? t : null; }
    function msToLocal(ms) {
        var d = new Date(ms), pad = function (n) { return n < 10 ? '0' + n : String(n); };
        return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()) + 'T' + pad(d.getHours()) + ':' + pad(d.getMinutes());
    }
    function defaultRange() { var now = new Date(), from = new Date(now.getFullYear(), now.getMonth(), now.getDate() - 7, 0, 0, 0, 0); return { from: from.getTime(), to: now.getTime() }; }
    function range() { var d = defaultRange(), from = localToMs($('fromInput').value), to = localToMs($('toInput').value); return { from: from === null ? d.from : from, to: to === null ? d.to : to }; }
    function sharedParams() {
        var r = range(), p = new URLSearchParams();
        p.set('from', String(r.from)); p.set('to', String(r.to));
        [['model', 'modelInput'], ['apikey', 'apikeyInput'], ['ip', 'ipInput'], ['type', 'typeInput'], ['backend', 'backendInput'], ['status', 'statusInput'], ['client', 'clientInput']].forEach(function (pair) { var value = $(pair[1]).value.trim(); if (value) p.set(pair[0], value); });
        return p;
    }
    function analysisParams() { var p = sharedParams(); var interval = $('intervalSelect').value; if (interval) p.set('interval', interval); p.set('dimension', $('dimensionSelect').value); p.set('orderBy', $('orderSelect').value); p.set('page', String(state.page)); p.set('pageSize', String(PAGE_SIZE)); p.set('topLimit', '8'); return p; }
    function metricsFilters() {
        var filters = {};
        [['model', 'modelInput'], ['apikey', 'apikeyInput'], ['ip', 'ipInput'], ['type', 'typeInput'], ['backend', 'backendInput'], ['client', 'clientInput']].forEach(function (pair) {
            var value = $(pair[1]).value.trim();
            if (value) filters[pair[0]] = value;
        });
        var status = $('statusInput').value.trim();
        if (status && /^-?\d+$/.test(status)) filters.status = Number(status);
        return filters;
    }
    function metricQuery(id, groupBy, metrics, orderBy, limit) {
        var r = range();
        return { id: id, from: r.from, to: r.to, groupBy: groupBy, metrics: metrics, orderBy: orderBy, limit: limit, filters: metricsFilters() };
    }
    function metricRequest(queries) {
        return fetch(METRICS_API, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ queries: queries }) }).then(function (r) {
            if (!r.ok) throw new Error('HTTP ' + r.status);
            return r.json();
        });
    }
    function metricItems(data, id, groupBy) {
        var query = data && data.queries && data.queries[id];
        return (query && query.items || []).map(function (item) {
            var name = item[groupBy];
            return { name: name === null || name === undefined ? 'Unknown' : String(name), requests: num(item.requests), success: num(item.success), errors: num(item.errors), promptTokens: num(item.promptTokens), completionTokens: num(item.completionTokens), totalTokens: num(item.totalTokens), avgLatencyMs: item.avgLatency == null ? null : num(item.avgLatency) };
        });
    }
    function compareEnabled() { return $('compareToggle').checked; }
    function previousParams(p) { var r = range(), duration = r.to - r.from, day = 86400000, days = Math.round(duration / day), start, previous = new URLSearchParams(p.toString()); start = (days >= 1 && Math.abs(duration - days * day) <= 2 * 3600000) ? r.from - days * day : r.from - duration; previous.set('from', String(start)); previous.set('to', String(r.from)); return previous; }
    function hasValue(object, key) { return !!object && object[key] !== null && object[key] !== undefined && isFinite(Number(object[key])); }
    function summaryRate(summary, key) { var requests = num(summary && summary.requests); return requests > 0 ? num(summary && summary[key]) / requests * 100 : null; }
    function summaryMetric(summary, key) { if (key === 'successRate') return summaryRate(summary, 'success'); if (key === 'errorRate') return summaryRate(summary, 'errors'); return hasValue(summary, key) ? num(summary[key]) : null; }
    function renderDelta(id, current, previous, positiveWhenUp) { var el = $(id), change; el.className = 'stat-delta neutral'; if (current === null || previous === null || previous === 0) { el.textContent = '—'; return; } change = (current - previous) / Math.abs(previous) * 100; if (!isFinite(change) || change === 0) { el.textContent = '—'; return; } el.textContent = (change > 0 ? '↑' : '↓') + Math.abs(change).toFixed(1) + '%'; el.className = 'stat-delta ' + ((change > 0) === positiveWhenUp ? 'positive' : 'negative'); }
    function renderKpiDeltas(summary, previous) { var keys = [{ key: 'requests', id: 'deltaRequests', positive: true }, { key: 'success', id: 'deltaSuccess', positive: true }, { key: 'errors', id: 'deltaErrors', positive: false }, { key: 'promptTokens', id: 'deltaPrompt', positive: true }, { key: 'completionTokens', id: 'deltaCompletion', positive: true }, { key: 'totalTokens', id: 'deltaTotal', positive: true }, { key: 'successRate', id: 'deltaSuccessRate', positive: true }, { key: 'errorRate', id: 'deltaErrorRate', positive: false }]; keys.forEach(function (item) { renderDelta(item.id, summaryMetric(summary, item.key), summaryMetric(previous && previous.summary, item.key), item.positive); }); }
    function setUpdated(ok) { if (!window.QQShell) return; QQShell.setStatus(ok ? 'ok' : 'down', ok ? undefined : '分析加载失败'); if (ok) QQShell.setUpdated(new Date()); }
    function renderWarnings(warnings) { var unique = []; (warnings || []).forEach(function (warning) { if (unique.indexOf(warning) < 0) unique.push(warning); }); var el = $('warnings'); el.hidden = !unique.length; el.textContent = unique.join(' · '); }
    function renderSummary(summary, previous) { var map = { requests: 'statRequests', success: 'statSuccess', errors: 'statErrors', promptTokens: 'statPrompt', completionTokens: 'statCompletion', totalTokens: 'statTotal', models: 'statModels', ips: 'statIps' }; Object.keys(map).forEach(function (key) { var el = $(map[key]); el.textContent = compact(summary && summary[key]); el.title = full(summary && summary[key]); }); var requests = num(summary && summary.requests), success = num(summary && summary.success), errors = num(summary && summary.errors); $('statSuccessRate').textContent = requests > 0 ? pct(success / requests * 100) : '-'; $('statErrorRate').textContent = requests > 0 ? pct(errors / requests * 100) : '-'; $('statErrors').title = '数据库 ' + full(summary && summary.dbErrors) + ' · 错误日志 ' + full(summary && summary.logErrors); renderKpiDeltas(summary, previous); }
    function chartColors() { var style = getComputedStyle(document.documentElement); var token = function (name) { return style.getPropertyValue(name).trim(); }; return { text: token('--text-secondary'), axis: token('--chart-axis-line'), split: token('--chart-split-line'), tooltip: token('--chart-tooltip-bg'), primary: token('--primary'), success: token('--success'), danger: token('--danger'), muted: token('--text-primary') }; }
    function chartOption(theme) {
        var c = chartColors(theme), trend = state.last && state.last.trend || [], previousTrend = state.previous && state.previous.trend || [], labels = trend.map(function (x) { return x.label || ''; }), sparse = labels.length <= 2, mode = state.trendMode, suffix = '', series, axisFormatter, previousSeries;
        var line = function (name, color, data, area, dashed) { return { name: name, type: 'line', smooth: true, showSymbol: sparse, symbolSize: 6, itemStyle: { color: color }, lineStyle: dashed ? { type: 'dashed', opacity: .75 } : undefined, areaStyle: area ? { color: color, opacity: .08 } : undefined, data: data }; };
        if (mode === 'tokens') {
            axisFormatter = compact;
            series = [line('请求Token', c.primary, trend.map(function (x) { return num(x.promptTokens); })), line('返回Token', c.success, trend.map(function (x) { return num(x.completionTokens); })), line('总Token', c.danger, trend.map(function (x) { return num(x.totalTokens); }))];
        } else if (mode === 'errorRate') {
            suffix = '%'; axisFormatter = function (v) { return v + '%'; };
            series = [line('错误率', c.danger, trend.map(function (x) { var total = num(x.success) + num(x.errors); return total > 0 ? num(x.errors) / total * 100 : 0; }), true)];
        } else if (mode === 'latency') {
            axisFormatter = function (v) { return fmtMs(v); };
            series = [line('平均时延', c.primary, trend.map(function (x) { return num(x.avgLatencyMs); }), true)];
        } else {
            axisFormatter = compact;
            series = [line('成功', c.success, trend.map(function (x) { return num(x.success); }), true), line('错误', c.danger, trend.map(function (x) { return num(x.errors); }), true)];
        }
        if (previousTrend.length && compareEnabled()) {
            if (mode === 'tokens') previousSeries = line('上一周期', c.muted, previousTrend.map(function (x) { return num(x.totalTokens); }), false, true);
            else if (mode === 'errorRate') previousSeries = line('上一周期', c.muted, previousTrend.map(function (x) { var total = num(x.success) + num(x.errors); return total > 0 ? num(x.errors) / total * 100 : 0; }), false, true);
            else if (mode === 'latency') previousSeries = line('上一周期', c.muted, previousTrend.map(function (x) { return num(x.avgLatencyMs); }), false, true);
            else previousSeries = line('上一周期', c.muted, previousTrend.map(function (x) { return num(x.success) + num(x.errors); }), false, true);
            series.push(previousSeries);
        }
        var fmtValue = mode === 'latency' ? function (v) { return fmtMs(v); } : function (v) { return full(v) + suffix; };
        return { animationDuration: 220, tooltip: { trigger: 'axis', backgroundColor: c.tooltip, borderColor: c.axis, textStyle: { color: c.muted }, formatter: function (items) { var text = esc(items[0] && items[0].axisValue); items.forEach(function (item) { text += '<br>' + esc(item.seriesName) + ': ' + esc(fmtValue(item.value)); }); return text; } }, legend: { top: 8, textStyle: { color: c.text } }, grid: { left: 56, right: 28, top: 46, bottom: 38 }, xAxis: { type: 'category', data: labels, axisLine: { lineStyle: { color: c.axis } }, axisLabel: { color: c.text, hideOverlap: true, formatter: function (value) { return String(value).replace(/^\d{4}-/, ''); } }, axisTick: { show: false } }, yAxis: { type: 'value', axisLine: { show: false }, axisLabel: { color: c.text, formatter: axisFormatter }, splitLine: { lineStyle: { color: c.split } } }, series: series };
    }
    function renderChart() { if (!window.echarts || !state.chart) return; state.chart.setOption(chartOption(window.QQShell ? QQShell.current() : 'light'), true); }
    function renderErrors(items) { $('errorsBody').innerHTML = items && items.length ? items.map(function (it) { return '<tr><td class="error-status">' + esc(it.status || '-') + '</td><td title="' + esc(it.model) + '">' + esc(it.model || '-') + '</td><td title="' + esc(it.backend) + '">' + esc(it.backend || '-') + '</td><td title="' + esc(it.error) + '">' + esc(it.error || '-') + '</td><td class="number" title="' + esc(full(it.count)) + '">' + esc(full(it.count)) + '</td></tr>'; }).join('') : '<tr class="empty-row"><td colspan="5">暂无错误数据</td></tr>'; }
    function renderDimensions(dimensions) { var items = dimensions && dimensions.items || []; $('dimensionsBody').innerHTML = items.length ? items.map(function (it) { return '<tr><td title="' + esc(it.name) + '">' + esc(it.name || '-') + '</td><td class="number" title="' + esc(full(it.requests)) + '">' + esc(compact(it.requests)) + '</td><td class="number" title="' + esc(full(it.success)) + '">' + esc(compact(it.success)) + '</td><td class="number" title="' + esc(full(it.errors)) + '">' + esc(compact(it.errors)) + '</td><td class="number" title="' + esc(full(it.promptTokens)) + '">' + esc(compact(it.promptTokens)) + '</td><td class="number" title="' + esc(full(it.completionTokens)) + '">' + esc(compact(it.completionTokens)) + '</td><td class="number" title="' + esc(full(it.totalTokens)) + '">' + esc(compact(it.totalTokens)) + '</td></tr>'; }).join('') : '<tr class="empty-row"><td colspan="7">暂无维度数据</td></tr>'; var total = num(dimensions && dimensions.total); var page = num(dimensions && dimensions.page) || 1; var size = num(dimensions && dimensions.pageSize) || PAGE_SIZE; $('dimensionPagerText').textContent = '共 ' + full(total) + (dimensions && dimensions.totalExact === false ? '+' : '') + ' 条'; $('pageText').textContent = '第 ' + page + ' 页'; $('prevPage').disabled = page <= 1; $('nextPage').disabled = page * size >= total; }
    function renderTop(items) { var list = items || [], max = list.reduce(function (v, x) { return Math.max(v, num(x.value)); }, 0); $('topDistribution').innerHTML = list.length ? list.map(function (it) { var value = num(it.value), width = max ? Math.max(2, value / max * 100) : 0; return '<div class="distribution-row"><span class="distribution-name" title="' + esc(it.name) + '">' + esc(it.name || '-') + '</span><span class="distribution-track"><span class="distribution-fill" style="width:' + width + '%"></span></span><span class="distribution-value" title="' + esc(full(value)) + '">' + esc(compact(value)) + '</span></div>'; }).join('') : '<div class="empty-row">暂无分布数据</div>'; }
    function renderLatency(latency) { var l = latency || {}; $('latAvg').textContent = l.avgMs == null ? '-' : fmtMs(l.avgMs); $('latP50').textContent = l.p50Ms == null ? '-' : fmtMs(l.p50Ms); $('latP95').textContent = l.p95Ms == null ? '-' : fmtMs(l.p95Ms); $('latP99').textContent = l.p99Ms == null ? '-' : fmtMs(l.p99Ms); $('latMax').textContent = l.maxMs == null ? '-' : fmtMs(l.maxMs); $('latTtft').textContent = l.avgTtftMs == null ? '-' : fmtMs(l.avgTtftMs); $('latP95Ttft').textContent = l.p95TtftMs == null ? '-' : fmtMs(l.p95TtftMs); }
    function relativeChange(current, previous) { return current !== null && previous !== null && previous > 0 ? (current - previous) / previous * 100 : null; }
    function renderAnomaly(summary, previous) { var banner = $('anomalyBanner'), content = $('anomalyContent'), latency = summary && summary.latency || {}, previousSummary = previous && previous.summary, previousLatency = previousSummary && previousSummary.latency || {}, errorRate = summaryRate(summary, 'errors'), previousErrorRate = summaryRate(previousSummary, 'errors'), p95 = hasValue(latency, 'p95Ms') ? num(latency.p95Ms) : null, previousP95 = hasValue(previousLatency, 'p95Ms') ? num(previousLatency.p95Ms) : null, requests = hasValue(summary, 'requests') ? num(summary.requests) : null, previousRequests = hasValue(previousSummary, 'requests') ? num(previousSummary.requests) : null, messages = [], critical = false, change;
        if (errorRate !== null && errorRate >= ANOMALY_THRESHOLDS.errorRateCritical) { messages.push('错误率达到 ' + pct(errorRate) + '，超过严重阈值'); critical = true; }
        if (p95 !== null && p95 >= ANOMALY_THRESHOLDS.p95Critical) { messages.push('P95 时延达到 ' + fmtMs(p95) + '，超过严重阈值'); critical = true; }
        change = relativeChange(errorRate, previousErrorRate); if (change !== null && change >= ANOMALY_THRESHOLDS.errorRateIncreaseWarning) messages.push('错误率环比上升 ' + pct(change) + '，请关注异常增加');
        change = relativeChange(requests, previousRequests); if (change !== null && change <= -ANOMALY_THRESHOLDS.requestsDecreaseWarning) messages.push('请求量环比下降 ' + pct(Math.abs(change)) + '，请确认流量变化');
        change = relativeChange(p95, previousP95); if (change !== null && change >= ANOMALY_THRESHOLDS.p95IncreaseWarning) messages.push('P95 时延环比上升 ' + pct(change) + '，请关注性能退化');
        if (state.anomalyDismissed || !messages.length) { banner.hidden = true; return; }
        banner.className = 'notice anomaly-banner ' + (critical ? 'critical' : 'warning'); content.innerHTML = '<ul class="anomaly-list">' + messages.map(function (message) { return '<li>' + esc(message) + '</li>'; }).join('') + '</ul><div class="anomaly-note">启发式阈值，仅供参考</div>'; banner.hidden = false;
    }
    function updateTrendSubtitle() { var subtitle = $('trendSubtitle'); if (!state.last || !state.previous || !compareEnabled()) { subtitle.textContent = '按时间聚合的成功与错误请求'; return; } subtitle.textContent = (state.last.trend || []).length === (state.previous.trend || []).length ? '按时间聚合的成功与错误请求' : '按时间聚合的成功与错误请求（上期桶数不同，按序号对齐）'; }
    function renderBackends(items) { var list = items || []; $('backendBody').innerHTML = list.length ? list.map(function (it) { var requests = num(it.requests), success = num(it.success), errors = num(it.errors), rate = requests > 0 ? success / requests * 100 : 0, cls = rate >= 99 ? 'ok' : (rate >= 95 ? 'warn' : 'bad'); return '<tr><td title="' + esc(it.name) + '">' + esc(it.name || '-') + '</td><td class="number" title="' + esc(full(requests)) + '">' + esc(compact(requests)) + '</td><td class="number"><span class="health-rate ' + cls + '">' + pct(rate) + '</span></td><td class="number" title="' + esc(full(errors)) + '">' + esc(compact(errors)) + '</td><td class="number">' + (it.avgLatencyMs == null ? '-' : esc(fmtMs(it.avgLatencyMs))) + '</td></tr>'; }).join('') : '<tr class="empty-row"><td colspan="5">暂无后端数据</td></tr>'; }
    function loadMetrics() {
        var dimension = $('dimensionSelect').value;
        var topDimension = $('topDimension').value;
        var queries = [
            metricQuery('dimensions', dimension, ['requests', 'success', 'errors', 'promptTokens', 'completionTokens', 'totalTokens'], $('orderSelect').value === 'tokens' ? 'totalTokens' : $('orderSelect').value, 10000),
            metricQuery('top', topDimension, ['requests'], 'requests', 8),
            metricQuery('backends', 'backend', ['requests', 'success', 'errors', 'avgLatency'], 'requests', 50)
        ];
        return metricRequest(queries).then(function (data) {
            var dimensions = metricItems(data, 'dimensions', dimension);
            var offset = (state.page - 1) * PAGE_SIZE;
            return { dimensions: { items: dimensions.slice(offset, offset + PAGE_SIZE), total: dimensions.length, page: state.page, pageSize: PAGE_SIZE, totalExact: dimensions.length < 10000 }, top: metricItems(data, 'top', topDimension).map(function (item) { return { name: item.name, value: item.requests }; }), backends: metricItems(data, 'backends', 'backend') };
        });
    }
    function renderMeta(data) { $('queryMeta').textContent = data.from && data.to ? new Date(num(data.from)).toLocaleString() + ' 至 ' + new Date(num(data.to)).toLocaleString() : '最近 7 天'; $('shardMeta').textContent = '数据分片：' + ((data.shards || []).join(', ') || '--'); $('dimensionSubtitle').textContent = '按' + ($('dimensionSelect').selectedOptions[0] ? $('dimensionSelect').selectedOptions[0].textContent : '维度') + '统计'; }
    function loadErrors(seq) { var p = sharedParams(); p.set('source', state.errorSource); p.set('limit', '20'); fetch(ERROR_API + '?' + p.toString()).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).then(function (data) { if (seq !== state.seq) return; state.errorWarnings = data.warnings || []; renderErrors(data.items || []); if (state.last) renderWarnings((state.last.warnings || []).concat(state.errorWarnings)); }).catch(function () { if (seq !== state.seq) return; state.errorWarnings = ['错误排行加载失败']; renderErrors([]); if (state.last) renderWarnings((state.last.warnings || []).concat(state.errorWarnings)); }); }
    function loadAnalysis() { var seq = ++state.seq, previousRequest; $('queryBtn').disabled = true; var p = analysisParams(); previousRequest = compareEnabled() ? fetch(API + '?' + previousParams(p).toString()).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).catch(function () { return null; }) : Promise.resolve(null); loadErrors(seq); return Promise.all([fetch(API + '?' + p.toString()).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }), loadMetrics().catch(function () { return { dimensions: { items: [], total: 0, page: 1, pageSize: PAGE_SIZE, totalExact: true }, top: [], backends: [] }; }), previousRequest]).then(function (results) { if (seq !== state.seq) return; var data = results[0], metricData = results[1]; var warnings = data.warnings || []; state.last = data; state.previous = results[2]; renderSummary(data.summary || {}, state.previous); renderWarnings(warnings); renderMeta(data); renderLatency((data.summary || {}).latency || {}); renderDimensions(metricData.dimensions); renderTop(metricData.top); renderBackends(metricData.backends); renderAnomaly(data.summary || {}, state.previous); updateTrendSubtitle(); renderChart(); setUpdated(true); }).catch(function () { if (seq === state.seq) { renderWarnings(['加载分析数据失败，请稍后重试']); setUpdated(false); } }).then(function () { if (seq === state.seq) $('queryBtn').disabled = false; }); }
    var FILTER_IDS = ['modelInput', 'apikeyInput', 'ipInput', 'typeInput', 'backendInput', 'statusInput', 'clientInput'];
    function syncClear(id) { var input = $(id); var btn = document.querySelector('[data-clear="' + id + '"]'); if (input && btn) btn.hidden = input.value.length === 0; }
    function syncAllClears() { FILTER_IDS.forEach(syncClear); }
    function reset() { var d = defaultRange(); $('fromInput').value = msToLocal(d.from); $('toInput').value = msToLocal(d.to); FILTER_IDS.forEach(function (id) { $(id).value = ''; }); $('intervalSelect').value = ''; $('dimensionSelect').value = 'model'; $('orderSelect').value = 'requests'; state.page = 1; syncAllClears(); loadAnalysis(); }
    function bind() {
        document.querySelectorAll('[data-clear]').forEach(function (btn) {
            var input = $(btn.getAttribute('data-clear'));
            if (!input) return;
            input.addEventListener('input', function () { syncClear(input.id); });
            btn.addEventListener('click', function () { input.value = ''; syncClear(input.id); input.focus(); });
        });
        $('queryBtn').addEventListener('click', function () { state.page = 1; loadAnalysis(); }); $('resetBtn').addEventListener('click', reset); $('dimensionSelect').addEventListener('change', function () { state.page = 1; loadAnalysis(); }); $('orderSelect').addEventListener('change', function () { state.page = 1; loadAnalysis(); }); $('topDimension').addEventListener('change', loadAnalysis); $('compareToggle').addEventListener('change', loadAnalysis); $('anomalyClose').addEventListener('click', function () { state.anomalyDismissed = true; $('anomalyBanner').hidden = true; }); $('prevPage').addEventListener('click', function () { if (state.page > 1) { state.page--; loadAnalysis(); } }); $('nextPage').addEventListener('click', function () { if (!state.last || !state.last.dimensions || state.page * (state.last.dimensions.pageSize || PAGE_SIZE) < num(state.last.dimensions.total)) { state.page++; loadAnalysis(); } }); $('trendMode').addEventListener('click', function (e) { var button = e.target.closest('button'); if (!button) return; state.trendMode = button.getAttribute('data-mode'); $('trendMode').querySelectorAll('button').forEach(function (b) { b.classList.toggle('active', b === button); }); renderChart(); }); $('errorSource').addEventListener('click', function (e) { var button = e.target.closest('button'); if (!button) return; state.errorSource = button.getAttribute('data-source'); $('errorSource').querySelectorAll('button').forEach(function (b) { b.classList.toggle('active', b === button); }); loadAnalysis(); }); window.addEventListener('resize', function () { if (state.chart) state.chart.resize(); }); }
    function hydrate() { var d = defaultRange(); $('fromInput').value = msToLocal(d.from); $('toInput').value = msToLocal(d.to); var p = new URLSearchParams(location.search); ['model', 'apikey', 'ip', 'type', 'backend', 'status', 'client'].forEach(function (key) { var value = p.get(key); if (value !== null) $(key + 'Input').value = value; }); if (p.get('dimension')) $('dimensionSelect').value = p.get('dimension'); if (p.get('interval')) $('intervalSelect').value = p.get('interval'); syncAllClears(); }
    hydrate(); bind(); if (window.echarts) { state.chart = echarts.init($('trendChart')); if (window.QQShell) QQShell.onThemeChange(renderChart); else renderChart(); } loadAnalysis();
    window.QQAnalysis = { reload: loadAnalysis, state: state };
})();
