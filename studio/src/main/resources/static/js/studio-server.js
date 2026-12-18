var GB_SIZE = 1024 * 1024 * 1024;

var lastUpdate = null;
var serverData = null;
var eventsData = {};
var serverChartCommands = null;
var opsPerSecHistory = {};
var serverRefreshTimer = null;

function updateServer(callback) {
  let currentDate = new Date();
  let currentSecond = currentDate.getHours() + ":" + currentDate.getMinutes() + ":" + currentDate.getSeconds();
  if (currentSecond == lastUpdate)
    // SKIP SAME SECOND
    return;

  lastUpdate = currentSecond;

  $("#serverSummaryLoading").show();

  jQuery
    .ajax({
      type: "GET",
      url: "api/v1/server",
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      $("#serverSummaryLoading").hide();
      let version = data.version;
      let buildInfo = '';
      let pos = data.version.indexOf("(build");
      if (pos > -1) {
        buildInfo = version.substring(pos);
        version = version.substring(0, pos).trim();
      }

      // Compact header label
      let compactLabel = "Connected to <b>" + escapeHtml(data.user) + "@" + escapeHtml(data.serverName) + "</b> - v." + escapeHtml(version);
      $("#serverConnectionLabel").html(compactLabel);

      // Popover details
      let popoverHtml = "<div style='margin-bottom:8px;font-weight:600;color:var(--text-primary);'>Server Details</div>";
      popoverHtml += "<div style='margin-bottom:6px;'><b>Server:</b> " + escapeHtml(data.user) + "@" + escapeHtml(data.serverName) + "</div>";
      if (data.instanceId)
        popoverHtml += "<div style='margin-bottom:6px;word-break:break-all;'><b>Instance ID:</b> <span style='font-family:monospace;font-size:0.82rem;'>" + escapeHtml(data.instanceId) + "</span></div>";
      popoverHtml += "<div style='margin-bottom:6px;'><b>Version:</b> " + escapeHtml(version) + "</div>";
      if (buildInfo)
        popoverHtml += "<div style='margin-bottom:6px;font-size:0.78rem;color:var(--text-muted);word-break:break-all;'><b>Build:</b> " + escapeHtml(buildInfo) + "</div>";
      if (data.metrics && data.metrics.profiler && data.metrics.profiler.configuration && data.metrics.profiler.configuration.description)
        popoverHtml += "<div style='font-size:0.78rem;color:var(--text-muted);'><b>Platform:</b> " + escapeHtml(data.metrics.profiler.configuration.description) + "</div>";
      $("#serverInfoPopoverBody").html(popoverHtml);

      serverData = data;

      // The id ArcadeDB generated for itself (also logged at startup): what to quote to ArcadeDB support and what to
      // paste into the customer portal. Hidden on a server too old to report one.
      if (data.instanceId) {
        $("#summInstanceId").text(data.instanceId);
        $("#summInstanceIdRow").show();
      } else {
        $("#summInstanceIdRow").hide();
      }

      displayServerSummary();
      displayMetrics();
      displayServerSettings();

      startServerRefreshTimer();

      if (callback) callback();
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      $("#serverSummaryLoading").hide();
      globalNotifyError(jqXHR.responseText);
    });
}

function renderDatabases(databases) {
  let result = '<table cellpadding="1" cellspacing="0" border="0" style="padding-left:50px;">';

  for (let i in databases) {
    let db = databases[i];
    result += "<tr><td>" + db.name + "</td><td><button enabled='false'></td>";
  }
  result += "</table>";

  return result;
}

function displayServerSettings() {
  if ($.fn.dataTable.isDataTable("#serverSettings"))
    try {
      $("#serverSettings").DataTable().destroy();
      $("#serverSettings").empty();
    } catch (e) {}

  var tableRecords = [];

  for (let i in serverData.settings) {
    let row = serverData.settings[i];

    let record = [];
    record.push(row.key);
    record.push(row.value);
    record.push(row.description);
    record.push(row.default);
    record.push(row.overridden);
    tableRecords.push(record);
  }

  $("#serverSettings").DataTable({
    paging: false,
    ordering: false,
    autoWidth: false,
    columns: [
      { title: "Key", width: "25%", render: renderEscaped },
      {
        title: "Value",
        width: "20%",
        render: function (data, type, row) {
          return "<a href='#'" + studioAction("updateServerSetting", [String(row[0]), String(row[1])]) + " class='studio-text-success'><b>" + escapeHtml(data) + "</b></a>";
        },
      },
      { title: "Description", width: "33%", render: renderEscaped },
      { title: "Default", width: "15%", render: renderEscaped },
      { title: "Overridden", width: "7%", render: renderEscaped },
    ],
    data: tableRecords,
  });
}

// #7223: the disk figures on the summary describe the filesystem the DATABASES live on, which on a container is a
// mounted volume and not the one the process was started in - so the card has to name it. A server that predates the
// field, or a reading taken before it existed, answers "" rather than "undefined".
function diskDirectoryOf(profiler) {
  return (profiler && profiler.diskDirectory && profiler.diskDirectory.value) || "";
}

function displayServerSummary() {
  var p = serverData.metrics.profiler || {};
  var ev = serverData.metrics.events || {};

  // CPU
  var cpuLoad = (p.cpuLoad && p.cpuLoad.perc != null) ? p.cpuLoad.perc : 0;
  $("#summCpu").text(globalFormatDouble(cpuLoad, 1) + "%");

  // JVM Heap
  var heapUsed = (p.ramHeapUsed && p.ramHeapUsed.space) || 0;
  var heapMax = (p.ramHeapMax && p.ramHeapMax.space) || 1;
  $("#summHeapUsed").text(globalFormatSpace(heapUsed));
  $("#summHeapMax").text(globalFormatSpace(heapMax));
  $("#summHeapBar").css("width", Math.round(heapUsed / heapMax * 100) + "%");

  // OS RAM
  var ramUsed = (p.ramOsUsed && p.ramOsUsed.space) || 0;
  var ramTotal = (p.ramOsTotal && p.ramOsTotal.space) || 1;
  $("#summRamUsed").text(globalFormatSpace(ramUsed));
  $("#summRamTotal").text(globalFormatSpace(ramTotal));
  $("#summRamBar").css("width", Math.round(ramUsed / ramTotal * 100) + "%");

  // Disk
  var diskFree = (p.diskFreeSpace && p.diskFreeSpace.space) || 0;
  var diskTotal = (p.diskTotalSpace && p.diskTotalSpace.space) || 1;
  // #7266: the server reports what is ALLOCATED on the volume, because the card cannot derive it: #7223 made
  // diskFreeSpace the USABLE space, which excludes the blocks the filesystem reserves for root, while diskTotalSpace
  // counts them - so "total - free" charged that reservation, 5% of an ext4 by default, to the databases. On a
  // 100 GB volume holding 1 GB it read as roughly 6 GB used, a constant offset that looks like data to anyone
  // watching the card for growth. A server older than the field leaves that difference as the only answer available.
  // Tested for null rather than truthiness so a genuine zero renders as zero (#5636).
  var diskUsed = (p.diskUsedSpace && p.diskUsedSpace.space != null) ? p.diskUsedSpace.space : (diskTotal - diskFree);
  $("#summDiskUsed").text(globalFormatSpace(diskUsed));
  $("#summDiskTotal").text(globalFormatSpace(diskTotal));
  $("#summDiskBar").css("width", Math.round(diskUsed / diskTotal * 100) + "%");
  // #7223: the figures above describe the filesystem the databases live on, which on a container is a mounted
  // volume and not the one the process was started in. Naming it is what makes them readable.
  var diskDir = diskDirectoryOf(p);
  // A non-breaking space keeps the line's height when there is nothing to name, so the card does not resize
  // between refreshes. Written as an escape because an invisible character in source is a trap.
  $("#summDiskDir").text(diskDir || "\u00a0").attr("title", diskDir);

  // Read Cache
  var cacheUsed = (p.readCacheUsed && p.readCacheUsed.space) || 0;
  var cacheMax = (p.cacheMax && p.cacheMax.space) || 1;
  $("#summCacheUsed").text(globalFormatSpace(cacheUsed));
  $("#summCacheMax").text(globalFormatSpace(cacheMax));
  $("#summCacheBar").css("width", Math.round(cacheUsed / cacheMax * 100) + "%");

  // Events
  $("#summErrors").text(ev.errors || 0);
  $("#summWarnings").text(ev.warnings || 0);
  $("#summInfo").text(ev.info || 0);
  $("#summHints").text(ev.hints || 0);

  // Transaction Operations summary and chart - use server-side rate tracking
  var opsRates = {
    "Queries":         { count: (p.queries && p.queries.count) || 0, rate: (p.queries && p.queries.reqPerMinLastMinute) || 0 },
    "Write Tx":        { count: (p.writeTx && p.writeTx.count) || 0, rate: (p.writeTx && p.writeTx.reqPerMinLastMinute) || 0 },
    "Read Tx":         { count: (p.readTx && p.readTx.count) || 0, rate: (p.readTx && p.readTx.reqPerMinLastMinute) || 0 },
    "Tx Rollbacks":    { count: (p.txRollbacks && p.txRollbacks.count) || 0, rate: (p.txRollbacks && p.txRollbacks.reqPerMinLastMinute) || 0 },
    "MVCC Contention": { count: (p.concurrentModificationExceptions && p.concurrentModificationExceptions.count) || 0, rate: (p.concurrentModificationExceptions && p.concurrentModificationExceptions.reqPerMinLastMinute) || 0 }
  };

  var totalOpsPerMin = 0;
  var totalOps = 0;
  for (var k in opsRates) {
    totalOps += opsRates[k].count;
    totalOpsPerMin += opsRates[k].rate;
  }

  $("#summOpsPerSec").text(globalFormatDouble(totalOpsPerMin, 1));
  $("#summOpsTotal").text(globalFormatDouble(totalOps, 0));

  // Database Operations line chart
  var currentDate = new Date();
  var x = currentDate.getHours() + ":" + String(currentDate.getMinutes()).padStart(2, "0") + ":" + String(currentDate.getSeconds()).padStart(2, "0");

  var series = [];
  for (var metricName in opsRates) {
    var opsPerMin = Math.round(opsRates[metricName].rate);

    var array = opsPerSecHistory[metricName];
    if (!array) {
      array = [];
      opsPerSecHistory[metricName] = array;
    }
    array.unshift({ x: x, y: opsPerMin });

    if (array.length > 50)
      array.pop();

    series.push({ name: metricName, data: array });
  }

  var style = getComputedStyle(document.documentElement);
  var option = serverCommandsChartOption(series,
    style.getPropertyValue("--border-ddd").trim() || "#e7e7e7",
    style.getPropertyValue("--bg-sidebar").trim() || "#f3f3f3");
  serverChartCommands = studioChartDraw(document.querySelector("#serverChartCommands"), option, 300, serverChartCommands);
}

/**
 * The ECharts option of the Database Operations chart: one line per operation, ops/min against the time each refresh
 * read them (`series` is `[{name, data: [{x: time text, y}]}]`, every series over the same times). `gridColor` draws the
 * grid lines and `stripeColor` every other row of the grid, as the theme defines them.
 */
function serverCommandsChartOption(series, gridColor, stripeColor) {
  var times = series.length > 0 ? series[0].data.map(function (point) {
    return point.x;
  }) : [];
  return {
    animation: false,
    tooltip: { trigger: "axis" },
    legend: { bottom: 0, textStyle: { fontSize: 11 } },
    grid: { left: 16, right: 24, top: 36, bottom: 40 },
    xAxis: { type: "category", data: times, boundaryGap: false },
    yAxis: {
      type: "value",
      name: "Ops/Min",
      minInterval: 1,
      axisLabel: {
        formatter: function (val) {
          return Math.round(val);
        }
      },
      splitLine: { lineStyle: { color: gridColor } },
      splitArea: { show: true, areaStyle: { color: [stripeColor, "transparent"], opacity: 0.5 } }
    },
    series: series.map(function (serie) {
      return {
        name: serie.name,
        type: "line",
        smooth: true,
        symbolSize: 2,
        lineStyle: { width: 2 },
        data: serie.data.map(function (point) {
          return point.y;
        })
      };
    })
  };
}

function displayMetrics() {
  var p = serverData.metrics.profiler || {};
  var m = serverData.metrics.meters || {};

  // Database Operations table (metrics with rate tracking)
  // The three page-merge counters (#5608) sit under MVCC Contention on purpose: a merge is contention the engine
  // absorbed instead of turning into a retry, and a decline is contention it refused to absorb.
  var rateTrackedMetrics = ["writeTx", "readTx", "txRollbacks", "queries", "concurrentModificationExceptions",
    "edgeAppendMerges", "txPageSlotMerges", "edgeListHeadMerges", "mergesDeclinedByCoverage"];
  var rateTrackedLabels = { writeTx: "Write Tx", readTx: "Read Tx", txRollbacks: "Tx Rollbacks", queries: "Queries",
    concurrentModificationExceptions: "MVCC Contention", edgeAppendMerges: "Edge-Append Page Merges",
    txPageSlotMerges: "Slot Page Merges", edgeListHeadMerges: "Edge-List Head Merges", mergesDeclinedByCoverage: "Page Merges Declined" };
  var dbOpsHtml = "";
  for (var i = 0; i < rateTrackedMetrics.length; i++) {
    var name = rateTrackedMetrics[i];
    var entry = p[name];
    if (!entry) continue;
    var count = entry.count || 0;
    var reqPerMin = entry.reqPerMinLastMinute || 0;
    dbOpsHtml += "<tr>";
    dbOpsHtml += "<td>" + escapeHtml(rateTrackedLabels[name]) + "</td>";
    dbOpsHtml += "<td class='text-end'>" + count.toLocaleString() + "</td>";
    dbOpsHtml += "<td class='text-end'>" + globalFormatDouble(reqPerMin, 1) + "</td>";
    dbOpsHtml += "</tr>";
  }
  $("#srvMetricDbOpsTable").html(dbOpsHtml || "<tr><td colspan='3' class='text-muted text-center'>No data.</td></tr>");

  // Profiler details table (remaining metrics without rate tracking)
  var skipProfiler = { cpuLoad: 1, ramHeapUsed: 1, ramHeapMax: 1, ramOsUsed: 1, ramOsTotal: 1,
    diskFreeSpace: 1, diskUsedSpace: 1, diskTotalSpace: 1, diskDirectory: 1, readCacheUsed: 1, cacheMax: 1, configuration: 1,
    writeTx: 1, readTx: 1, txRollbacks: 1, queries: 1, concurrentModificationExceptions: 1,
    edgeAppendMerges: 1, txPageSlotMerges: 1, edgeListHeadMerges: 1, mergesDeclinedByCoverage: 1 };
  var profilerHtml = "";
  var profilerNames = Object.keys(p).sort();
  for (var i = 0; i < profilerNames.length; i++) {
    var name = profilerNames[i];
    if (skipProfiler[name]) continue;
    var entry = p[name];
    var val = "";
    if (entry.perc != null) val = globalFormatDouble(entry.perc, 2) + "%";
    // #5636: no `&& entry.count != 0` here. A counter sitting at zero is DATA; skipping the whole row left the
    // operator unable to tell "this is zero" from "this is not reported", which is backwards for a health signal
    // whose good state IS zero. Only a stat reporting none of perc/count/space/value is genuinely absent.
    else if (entry.count != null) val = globalFormatDouble(entry.count, 0);
    else if (entry.space != null) val = globalFormatSpace(entry.space);
    else if (entry.value != null) val = entry.value;
    else continue;
    profilerHtml += "<tr><td>" + escapeHtml(name) + "</td><td class='text-end'>" + escapeHtml(String(val)) + "</td></tr>";
  }
  $("#srvMetricProfilerTable").html(profilerHtml || "<tr><td colspan='2' class='text-muted text-center'>No additional profiler data.</td></tr>");

  // HTTP Meters table
  var meterNames = Object.keys(m).sort();
  var metersHtml = "";
  for (var i = 0; i < meterNames.length; i++) {
    var name = meterNames[i];
    var meter = m[name];
    var reqPerMin = meter.reqPerMinLastMinute || 0;
    metersHtml += "<tr>";
    metersHtml += "<td>" + escapeHtml(name) + "</td>";
    metersHtml += "<td class='text-end'>" + (meter.count != null ? Math.round(meter.count).toLocaleString() : "-") + "</td>";
    metersHtml += "<td class='text-end'>" + globalFormatDouble(reqPerMin, 1) + "</td>";
    metersHtml += "</tr>";
  }
  $("#srvMetricMetersTable").html(metersHtml || "<tr><td colspan='3' class='text-muted text-center'>No HTTP meters available.</td></tr>");

  // Renders a gauge the pool may not publish at all: absent means "not applicable to this pool",
  // which is different from zero and must not be shown as one.
  function gaugeOrDash(pool, key) {
    return pool[key] === undefined || pool[key] === null ? "<span class='text-muted'>-</span>"
        : Math.round(pool[key]).toLocaleString();
  }

  // Executor Pools table - rendered from metrics.executors. Server-side keys are populated by
  // PoolMetrics; expected pool names are "query" (QueryEngineManager), "sparse_vector"
  // (SparseVectorScoringPool) and "parallel_scan" (ParallelScanProducerPool). Each pool's gauges
  // are: pool.size, pool.active, queue.depth, queue.capacity_remaining, tasks.completed,
  // tasks.caller_run_fallbacks, tasks.reclaimed. The sparse-vector pool adds pool.reserved, queries.in_flight and
  // queries.split, which explain its per-query decision to parallelise or not (#4085). The per-server pools
  // (security_refresh, and on an HA node security_seed and security_catch_up) add tasks.coalesced (#7856). The
  // other HA per-instance pools (#8856) add tasks.rejected where they refuse work (snapshot_install,
  // channel_recovery) and tasks.coalesced where they skip work already queued (channel_recovery).
  // "query_admission" is not a pool but the gate HTTP queries wait at (#9518): Active / Size are the running queries and
  // arcadedb.queryMaxConcurrent, Queue Depth the waiting ones, Rejected the ones refused with a 503.
  var ex = serverData.metrics.executors || {};
  var executorRowLabels = { "query": "Query Parallelism", "sparse_vector": "Sparse Vector Scoring",
      "parallel_scan": "Parallel Scan Producers", "async_command": "Async DDL Commands",
      "security_refresh": "Security Permission Refresh", "security_seed": "HA Security Seed",
      "security_catch_up": "HA Security Catch-Up", "snapshot_install": "HA Snapshot Install",
      "sm_lifecycle": "HA State Machine Lifecycle", "database_deleter": "HA Dropped Database Deleter",
      "channel_recovery": "HA Channel Recovery", "stalled_resync": "HA Stalled Replica Resync",
      "query_admission": "Query Admission Gate" };
  var executorPoolNames = Object.keys(ex).sort();
  var executorsHtml = "";
  for (var i = 0; i < executorPoolNames.length; i++) {
    var poolKey = executorPoolNames[i];
    var pool = ex[poolKey] || {};
    var label = executorRowLabels[poolKey] || poolKey;
    var fallbacks = Math.round(pool["tasks.caller_run_fallbacks"] || 0);
    // Highlight the saturation cell so the operator's eye catches it. Anything > 0 means the
    // pool has had to fall back to caller-runs at least once - the metric they should care about
    // most for capacity tuning.
    var fallbackCellClass = fallbacks > 0 ? "text-end text-warning fw-bold" : "text-end";
    executorsHtml += "<tr>";
    executorsHtml += "<td>" + escapeHtml(label) + " <span class='text-muted small'>(" + escapeHtml(poolKey) + ")</span></td>";
    executorsHtml += "<td class='text-end'>" + Math.round(pool["pool.active"] || 0).toLocaleString()
        + " / " + Math.round(pool["pool.size"] || 0).toLocaleString() + "</td>";
    executorsHtml += "<td class='text-end'>" + Math.round(pool["queue.depth"] || 0).toLocaleString() + "</td>";
    executorsHtml += "<td class='text-end'>" + Math.round(pool["queue.capacity_remaining"] || 0).toLocaleString() + "</td>";
    executorsHtml += "<td class='text-end'>" + Math.round(pool["tasks.completed"] || 0).toLocaleString() + "</td>";
    executorsHtml += "<td class='" + fallbackCellClass + "'>" + fallbacks.toLocaleString() + "</td>";
    // Reclaimed (#6568): queued tasks a caller about to wait for them ran itself. Deliberately NOT
    // highlighted like the fallback cell - it is the pool being busy rather than full, and it is the
    // mechanism that keeps a blocking fan-out from deadlocking, so a non-zero value is healthy.
    executorsHtml += "<td class='text-end'>" + Math.round(pool["tasks.reclaimed"] || 0).toLocaleString() + "</td>";
    // Coalesced (#7856): tasks a one-slot per-server pool did not run because the one already queued covers
    // them. Only those pools publish it, so the singleton pools show "-" - and it is not highlighted, since a
    // coalesced refresh is the design working; the number to worry about is one climbing on a quiet node.
    executorsHtml += "<td class='text-end'>" + gaugeOrDash(pool, "tasks.coalesced") + "</td>";
    // Rejected (#8856): tasks an abort-policy per-server pool refused while running, which nothing ran in their
    // place. Unlike Coalesced this is loss, so a non-zero value is highlighted like the fallback cell.
    var rejectedCellClass = (pool["tasks.rejected"] || 0) > 0 ? "text-end text-warning fw-bold" : "text-end";
    executorsHtml += "<td class='" + rejectedCellClass + "'>" + gaugeOrDash(pool, "tasks.rejected") + "</td>";
    // Split-decision columns (#4085). Only the sparse-vector pool decides per query whether to
    // parallelise, so a pool that does not report them shows "-" rather than a zero that would read
    // as "nothing is splitting" when the concept simply does not apply. "Queries Split" is the
    // decision, not the outcome: under caller-runs a submitted range executes inline on the caller,
    // so it pairs with the Caller-Run Fallbacks column to the left.
    executorsHtml += "<td class='text-end'>" + gaugeOrDash(pool, "pool.reserved") + "</td>";
    executorsHtml += "<td class='text-end'>" + gaugeOrDash(pool, "queries.in_flight") + "</td>";
    executorsHtml += "<td class='text-end'>" + gaugeOrDash(pool, "queries.split") + "</td>";
    executorsHtml += "</tr>";
  }
  $("#srvMetricExecutorsTable").html(executorsHtml || "<tr><td colspan='12' class='text-muted text-center'>No executor pool metrics available.</td></tr>");

  // Sparse Vector Indexes table - rendered from metrics.sparseVectorIndexes. Shape:
  //   { dbName: { typeIndexName: { memtablePostings, segmentCount, totalPostings } } }
  // The card is hidden when no database has any sparse-vector indexes (the common case for
  // installs that don't use LSM_SPARSE_VECTOR), so it doesn't take up real estate by default.
  var spIdx = serverData.metrics.sparseVectorIndexes || {};
  var spDbNames = Object.keys(spIdx).sort();
  var spHtml = "";
  for (var i = 0; i < spDbNames.length; i++) {
    var dbName = spDbNames[i];
    var indexes = spIdx[dbName] || {};
    var indexNames = Object.keys(indexes).sort();
    for (var j = 0; j < indexNames.length; j++) {
      var idxName = indexNames[j];
      var entry = indexes[idxName] || {};
      spHtml += "<tr>";
      spHtml += "<td>" + escapeHtml(dbName) + "</td>";
      spHtml += "<td><code>" + escapeHtml(idxName) + "</code></td>";
      spHtml += "<td class='text-end'>" + Math.round(entry.memtablePostings || 0).toLocaleString() + "</td>";
      spHtml += "<td class='text-end'>" + Math.round(entry.segmentCount || 0).toLocaleString() + "</td>";
      spHtml += "<td class='text-end'>" + Math.round(entry.totalPostings || 0).toLocaleString() + "</td>";
      spHtml += "</tr>";
    }
  }
  if (spHtml === "") {
    $("#srvSparseVectorCard").hide();
  } else {
    $("#srvMetricSparseVectorTable").html(spHtml);
    $("#srvSparseVectorCard").show();
  }
}

function updateServerSetting(key, value) {
  let html = "<b>" + escapeHtml(key) + "</b> = <input class='form-control mt-2' id='updateSettingInput' value='" + escapeHtml(value) + "' " +
    "data-enter-click='globalModalConfirmBtn'>";
  html += "<br><p><i>The update will not be persistent and will be reset at the next restart of the server.</i></p>";

  globalPrompt("Update Server Setting", html, "Update", function() {
    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/server",
        data: JSON.stringify({
          language: "sql",
          command: "set server setting " + key + " " + $("#updateSettingInput").val(),
        }),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        if (data.error) {
          $("#authorizationCodeMessage").html(data.error);
          return false;
        }
        displayServerSettings();
        return true;
      });
  });
}

function toggleServerInfoPopover() {
  var el = document.getElementById('serverInfoPopover');
  if (el.style.display === 'none')
    el.style.display = 'block';
  else
    el.style.display = 'none';
}

// Close popover when clicking outside
document.addEventListener('click', function(e) {
  var popover = document.getElementById('serverInfoPopover');
  var trigger = document.getElementById('serverConnectionCompact');
  if (popover && trigger && !trigger.contains(e.target) && !popover.contains(e.target))
    popover.style.display = 'none';
});

function loadServerSessions() {
  jQuery
    .ajax({
      type: "GET",
      url: "api/v1/sessions",
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      if ($.fn.dataTable.isDataTable("#serverSessions")) {
        try {
          $("#serverSessions").DataTable().destroy();
          $("#serverSessions").empty();
        } catch (e) {}
      }

      var tableRecords = [];

      for (let i in data.result) {
        let session = data.result[i];

        let record = [];
        record.push(session.user);
        record.push(formatDateTime(session.createdAt));
        record.push(formatDateTime(session.lastUpdate));
        record.push(session.sourceIp || "");
        record.push(truncateUserAgent(session.userAgent));
        record.push(formatLocation(session.country, session.city));
        record.push(session.token);
        tableRecords.push(record);
      }

      $("#serverSessions").DataTable({
        paging: true,
        ordering: true,
        order: [[1, "desc"]],
        pageLength: 25,
        columns: [
          { title: "User", width: "10%", render: renderEscaped },
          { title: "Created", width: "15%", render: renderEscaped },
          { title: "Last Activity", width: "15%", render: renderEscaped },
          { title: "IP Address", width: "12%", render: renderEscaped },
          {
            title: "User Agent",
            width: "25%",
            render: function (data, type, row) {
              if (type === "display" && data) {
                return '<span title="' + escapeHtml(row[4]) + '">' + escapeHtml(data) + "</span>";
              }
              return data;
            },
          },
          { title: "Location", width: "10%", render: renderEscaped },
          {
            title: "Token",
            width: "13%",
            render: function (data, type, row) {
              if (type === "display" && data) {
                // Show truncated token with copy button
                let shortToken = data.substring(0, 12) + "...";
                return (
                  '<span class="text-muted" title="' +
                  escapeHtml(data) +
                  '">' +
                  escapeHtml(shortToken) +
                  "</span>"
                );
              }
              return data;
            },
          },
        ],
        data: tableRecords,
      });
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      globalNotifyError(jqXHR.responseText);
    });
}

// ---------------------------------------------------------------------------------------------
// Running queries (issue #9689): the "list queries" / "terminate query" server commands
// ---------------------------------------------------------------------------------------------

var runningQueriesRefreshTimer = null;
// Which "list queries" answer the table may show: only the latest request's, so a slow one never brings back a row a
// later answer (one sent after a terminate) has already removed
var runningQueriesRequestSequence = 0;

/** Whether the answer to request {@code sequence} is still the one to show, {@code latest} being the last one sent. */
function isCurrentRunningQueriesResponse(sequence, latest) {
  return sequence === latest;
}

/** How long a statement has been running, for a person: 350 ms, 12.3 s, 4m 05s, 2h 03m. */
function formatRunningQueryElapsed(ms) {
  if (ms == null || isNaN(ms) || ms < 0) return "";
  if (ms < 1000) return Math.round(ms) + " ms";
  if (ms < 60000) return (ms / 1000).toFixed(1) + " s";
  const totalSeconds = Math.floor(ms / 1000);
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;
  if (hours > 0) return hours + "h " + String(minutes).padStart(2, "0") + "m";
  return minutes + "m " + String(seconds).padStart(2, "0") + "s";
}

/** The rows of the running-queries table, from the "list queries" result: plain values, oldest statement first. */
function buildRunningQueryRows(queries) {
  const rows = [];
  if (!Array.isArray(queries)) return rows;
  for (const q of queries) {
    if (q == null) continue;
    let status = q.terminating ? "terminating" : "running";
    if (q.forwardedTo) status += " (on " + q.forwardedTo + ")";
    rows.push([
      q.id || "",
      q.database || "",
      q.user || "",
      q.protocol || "",
      q.language || "",
      q.text || "",
      q.tag || "",
      q.elapsedMs != null ? q.elapsedMs : null,
      status,
    ]);
  }
  rows.sort(function (a, b) {
    return (b[7] || 0) - (a[7] || 0);
  });
  return rows;
}

/** The server command that terminates a running statement: its id is the only argument, so it must be a single token. */
function buildTerminateQueryCommand(id) {
  if (id == null) return null;
  const trimmed = String(id).trim();
  if (trimmed === "" || /\s/.test(trimmed)) return null;
  return "terminate query " + trimmed;
}

/** What the server answered a terminate with, for the notification. */
function describeTerminateOutcome(status) {
  switch (status) {
    case "terminated":
      return { text: "The query has been terminated and what it wrote rolled back", type: "success" };
    case "completed":
      return { text: "The query completed before it could be terminated: what it did stands", type: "warning" };
    case "terminating":
      return { text: "The query has been asked to stop and has not stopped yet", type: "warning" };
    default:
      return { text: "The query is no longer running", type: "info" };
  }
}

function loadRunningQueries() {
  const sequence = ++runningQueriesRequestSequence;
  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/server",
      data: JSON.stringify({ command: "list queries" }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      if (!isCurrentRunningQueriesResponse(sequence, runningQueriesRequestSequence)) return;
      const rows = buildRunningQueryRows(data.result);

      if ($.fn.dataTable.isDataTable("#serverRunningQueries")) {
        const table = $("#serverRunningQueries").DataTable();
        table.clear();
        table.rows.add(rows);
        table.draw(false);
        return;
      }

      $("#serverRunningQueries").DataTable({
        paging: true,
        ordering: true,
        order: [[7, "desc"]],
        pageLength: 25,
        language: { emptyTable: "No queries running" },
        columns: [
          { title: "Id", width: "9%", render: renderEscaped },
          { title: "Database", width: "8%", render: renderEscaped },
          { title: "User", width: "7%", render: renderEscaped },
          { title: "Protocol", width: "6%", render: renderEscaped },
          { title: "Language", width: "6%", render: renderEscaped },
          {
            title: "Statement",
            width: "38%",
            render: function (data, type) {
              if (type !== "display") return data;
              return '<code style="white-space: pre-wrap; word-break: break-word;">' + escapeHtml(data) + "</code>";
            },
          },
          { title: "Tag", width: "7%", render: renderEscaped },
          {
            title: "Elapsed",
            width: "7%",
            render: function (data, type) {
              return type === "display" ? escapeHtml(formatRunningQueryElapsed(data)) : data;
            },
          },
          { title: "Status", width: "7%", render: renderEscaped },
          {
            title: "",
            width: "5%",
            orderable: false,
            data: null,
            render: function (data, type, row) {
              if (type !== "display") return "";
              return (
                '<button class="btn btn-sm btn-outline-danger running-query-terminate" data-id="' +
                escapeHtml(row[0]) +
                '" title="Terminate this query"><i class="fa fa-stop"></i></button>'
              );
            },
          },
        ],
        data: rows,
      });
    })
    .fail(function (jqXHR) {
      globalNotifyError(jqXHR.responseText);
    });
}

function renderEscaped(data, type) {
  return type === "display" ? escapeHtml(data == null ? "" : String(data)) : data;
}

function terminateRunningQuery(id) {
  const command = buildTerminateQueryCommand(id);
  if (command == null) return;

  globalConfirm("Terminate Query", "Terminate the query <b>" + escapeHtml(id) + "</b>? Its transaction is rolled back.", "warning", function () {
    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/server",
        data: JSON.stringify({ command: command, wait: 5000 }),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        const outcome = describeTerminateOutcome(data.result ? data.result.status : null);
        globalNotify("Terminate Query", escapeHtml(outcome.text), outcome.type);
        loadRunningQueries();
      })
      .fail(function (jqXHR) {
        globalNotifyError(jqXHR.responseText);
      });
  });
}

function startRunningQueriesRefreshTimer() {
  if (runningQueriesRefreshTimer != null) {
    clearInterval(runningQueriesRefreshTimer);
    runningQueriesRefreshTimer = null;
  }
  const seconds = parseInt($("#runningQueriesRefresh").val(), 10);
  if (seconds > 0)
    runningQueriesRefreshTimer = setInterval(function () {
      // Only while the tab is on screen: a hidden table needs no polling
      if (studioCurrentTab == "server" && $("#tab-server-queries-sel").hasClass("active")) loadRunningQueries();
    }, seconds * 1000);
}

function formatDateTime(timestamp) {
  if (!timestamp) return "";
  let date = new Date(timestamp);
  return (
    date.toLocaleDateString() +
    " " +
    date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" })
  );
}

function truncateUserAgent(userAgent) {
  if (!userAgent) return "";
  // Extract browser name and version from user agent
  let match = userAgent.match(/(Chrome|Firefox|Safari|Edge|Opera|MSIE|Trident)[\/\s]?(\d+(\.\d+)?)?/i);
  if (match) {
    return match[1] + (match[2] ? " " + match[2] : "");
  }
  // Fallback: truncate if too long
  if (userAgent.length > 30) {
    return userAgent.substring(0, 30) + "...";
  }
  return userAgent;
}

function formatLocation(country, city) {
  if (!country && !city) return "";
  if (city && country) return city + ", " + country;
  return country || city || "";
}

function getServerEvents(file) {
  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/server",
      data: JSON.stringify({ command: "get server events" + (file != null ? " " + file : "") }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      eventsData = data;

      let html = "";
      for (let i in data.result.files) {
        let file = data.result.files[i];
        html += "<option value='" + escapeHtml(file) + "'" + (i == 0 ? " selected" : "") + ">" + escapeHtml(file) + "</option>";
      }
      $("#serverEventsFile").html(html);

      // BUILD SELECT FOR FILTERING BASED ON REAL VALUES
      let components = { ALL: true };
      let databases = { ALL: true };
      for (let i in eventsData.result.events) {
        let event = eventsData.result.events[i];

        if (event.component != null) {
          if (components[event.component] == null) components[event.component] = true;
        }
        if (event.db != null) {
          if (databases[event.db] == null) databases[event.db] = true;
        }
      }

      html = "";
      for (comp in components) html += "<option value='" + escapeHtml(comp) + "'>" + escapeHtml(comp) + "</option>";
      $("#serverEventsComponent").html(html);

      html = "";
      for (db in databases) html += "<option value='" + escapeHtml(db) + "'>" + escapeHtml(db) + "</option>";
      $("#serverEventsDb").html(html);

      filterServerEvents();
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      globalNotifyError(jqXHR.responseText);
    });
}

function filterServerEvents() {
  if ($.fn.dataTable.isDataTable("#serverEvents"))
    try {
      $("#serverEvents").DataTable().destroy();
      $("#serverEvents").empty();
    } catch (e) {}

  let serverEventsType = $("#serverEventsType").val();
  let serverEventsComponent = $("#serverEventsComponent").val();
  let serverEventsDb = $("#serverEventsDb").val();

  let rows = [];

  let serverEventsSummaryErrors = 0;
  let serverEventsSummaryWarnings = 0;
  let serverEventsSummaryInfo = 0;
  let serverEventsSummaryHints = 0;

  for (let i in eventsData.result.events) {
    let event = eventsData.result.events[i];

    if (serverEventsType != null && serverEventsType.length > 0 && serverEventsType != "ALL" && serverEventsType != event.type)
      // FILTER IT OUT
      continue;

    if (serverEventsComponent != null && serverEventsComponent.length > 0 && serverEventsComponent != "ALL" && serverEventsComponent != event.component)
      // FILTER IT OUT
      continue;

    if (serverEventsDb != null && serverEventsDb.length > 0 && serverEventsDb != "ALL" && serverEventsDb != event.db)
      // FILTER IT OUT
      continue;

    let row = [];
    row.push(event.time != null ? event.time : "");
    row.push(event.type != null ? event.type : "");
    row.push(event.component != null ? event.component : "");
    row.push(event.db != null ? event.db : "");
    row.push(event.message != null ? event.message : "");
    rows.push(row);
  }

  $("#serverEvents").DataTable({
    paging: true,
    ordering: false,
    columns: [
      { title: "Time", width: "10%", render: renderEscaped },
      { title: "Type", width: "10%", render: renderEscaped },
      { title: "Component", width: "10%", render: renderEscaped },
      { title: "Database", width: "10%", render: renderEscaped },
      { title: "Message", width: "60%", render: renderEscaped },
    ],
    data: rows,
  });
}

function refreshCurrentServerTab() {
  var activeTab = $("#tabs-database .nav-link.active").attr("id");
  if (activeTab === "tab-server-sessions-sel")
    loadServerSessions();
  else if (activeTab === "tab-server-queries-sel")
    loadRunningQueries();
  else if (activeTab === "tab-server-events-sel")
    getServerEvents();
  else if (activeTab === "tab-server-backup-sel")
    loadBackupConfig();
  else if (activeTab === "tab-server-mcp-sel")
    loadMCPConfig();
  else
    updateServer();
}

function startServerRefreshTimer(userChange) {
  if (serverRefreshTimer != null) clearTimeout(serverRefreshTimer);

  const serverRefreshTimeoutInSecs = $("#serverRefreshTimeout").val();
  if (serverRefreshTimeoutInSecs > 0) {
    serverRefreshTimer = setTimeout(function () {
      if (studioCurrentTab == "server") updateServer();
    }, serverRefreshTimeoutInSecs * 1000);
  }

  if (userChange) globalSetCookie("serverRefreshTimeoutInSecs", serverRefreshTimeoutInSecs, 365);
}

// Backup configuration data
var backupConfigData = null;
var backupConfigLoaded = false;

function loadBackupConfig() {
  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/server",
      data: JSON.stringify({ command: "get backup config" }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      backupConfigData = data;
      backupConfigLoaded = true;

      if (data.config == null || data.config === "null") {
        $("#backupStatusMessage").html(
          'Auto-backup is not configured. <a href="#"' + studioAction("enableBackupConfig") + ' data-prevent-default>Click here</a> to create a default configuration.'
        );
        $("#backupConfigForm").hide();
        $("#backupConfigStatus").show();
      } else {
        // Config exists - show it
        if (!data.enabled && data.message) {
          // Config saved but plugin not active
          $("#backupStatusMessage").html(
            '<i class="fa fa-exclamation-triangle text-warning"></i> ' + escapeHtml(data.message)
          );
          $("#backupConfigStatus").show();
        } else if (data.enabled) {
          $("#backupConfigStatus").hide();
        } else {
          $("#backupStatusMessage").html(
            '<i class="fa fa-info-circle text-info"></i> Configuration saved. Restart server to enable auto-backup.'
          );
          $("#backupConfigStatus").show();
        }
        $("#backupConfigForm").show();
        populateBackupConfigForm(data.config);
      }
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      $("#backupStatusMessage").html("Error loading backup configuration: " + escapeHtml(jqXHR.responseText));
      backupConfigLoaded = false;
    });
}

function enableBackupConfig() {
  // Create default config
  backupConfigData = {
    enabled: true,
    config: {
      version: 1,
      enabled: true,
      backupDirectory: "./backups",
      defaults: {
        enabled: true,
        runOnServer: "$leader",
        schedule: {
          type: "frequency",
          frequencyMinutes: 60,
        },
        retention: {
          maxFiles: 10,
        },
      },
    },
  };

  $("#backupConfigStatus").hide();
  $("#backupConfigForm").show();
  populateBackupConfigForm(backupConfigData.config);
}

function populateBackupConfigForm(config) {
  $("#backupEnabled").val(config.enabled ? "true" : "false");
  $("#backupDirectory").val(config.backupDirectory || "./backups");

  if (config.defaults) {
    var defaults = config.defaults;
    $("#backupRunOnServer").val(defaults.runOnServer || "$leader");

    if (defaults.schedule) {
      var schedType = defaults.schedule.type || "frequency";
      $("#backupScheduleType").val(schedType);
      toggleBackupScheduleFields();

      if (schedType === "frequency") {
        $("#backupFrequency").val(defaults.schedule.frequencyMinutes || 60);
      } else if (schedType === "cron") {
        $("#backupCron").val(defaults.schedule.expression || "");
      }

      if (defaults.schedule.timeWindow) {
        $("#backupWindowStart").val(defaults.schedule.timeWindow.start || "");
        $("#backupWindowEnd").val(defaults.schedule.timeWindow.end || "");
      }
    }

    if (defaults.retention) {
      $("#backupMaxFiles").val(defaults.retention.maxFiles || 10);

      if (defaults.retention.tiered) {
        $("#backupUseTiered").prop("checked", true);
        toggleTieredRetention();
        $("#backupHourly").val(defaults.retention.tiered.hourly || 24);
        $("#backupDaily").val(defaults.retention.tiered.daily || 7);
        $("#backupWeekly").val(defaults.retention.tiered.weekly || 4);
        $("#backupMonthly").val(defaults.retention.tiered.monthly || 12);
        $("#backupYearly").val(defaults.retention.tiered.yearly || 3);
      }
    }
  }
}

function toggleBackupScheduleFields() {
  var schedType = $("#backupScheduleType").val();
  if (schedType === "frequency") {
    $("#backupFrequencyGroup").show();
    $("#backupCronGroup").hide();
  } else {
    $("#backupFrequencyGroup").hide();
    $("#backupCronGroup").show();
  }
}

function toggleTieredRetention() {
  if ($("#backupUseTiered").is(":checked")) {
    $("#tieredRetentionGroup").show();
  } else {
    $("#tieredRetentionGroup").hide();
  }
}

function saveBackupConfig() {
  var config = {
    version: 1,
    enabled: $("#backupEnabled").val() === "true",
    backupDirectory: $("#backupDirectory").val(),
    defaults: {
      enabled: true,
      runOnServer: $("#backupRunOnServer").val(),
      schedule: {
        type: $("#backupScheduleType").val(),
      },
      retention: {
        maxFiles: parseInt($("#backupMaxFiles").val()),
      },
    },
  };

  // Add schedule-specific fields
  if (config.defaults.schedule.type === "frequency") {
    config.defaults.schedule.frequencyMinutes = parseInt($("#backupFrequency").val());
  } else if (config.defaults.schedule.type === "cron") {
    config.defaults.schedule.expression = $("#backupCron").val();
  }

  // Add time window if specified
  var windowStart = $("#backupWindowStart").val();
  var windowEnd = $("#backupWindowEnd").val();
  if (windowStart && windowEnd) {
    config.defaults.schedule.timeWindow = {
      start: windowStart,
      end: windowEnd,
    };
  }

  // Add tiered retention if enabled
  if ($("#backupUseTiered").is(":checked")) {
    config.defaults.retention.tiered = {
      hourly: parseInt($("#backupHourly").val()),
      daily: parseInt($("#backupDaily").val()),
      weekly: parseInt($("#backupWeekly").val()),
      monthly: parseInt($("#backupMonthly").val()),
      yearly: parseInt($("#backupYearly").val()),
    };
  }

  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/server",
      data: JSON.stringify({
        command: "set backup config",
        config: config,
      }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      globalNotify("Backup Configuration", "Configuration saved successfully", "success");
      loadBackupConfig();
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      globalNotifyError(jqXHR.responseText);
    });
}

// MCP configuration
var mcpConfigData = null;
var mcpConfigLoaded = false;

// A 404 on the MCP routes means this distribution was built without the MCP module, which is a build-time
// choice rather than a failure. Every other status is a genuine error and must still surface.
function isMCPModuleAbsent(jqXHR) {
  return !!jqXHR && jqXHR.status === 404;
}

function showMCPModuleAbsent() {
  $("#mcpConfigForm").html(
    '<div class="alert alert-secondary" style="font-size: 0.85rem;">' +
      "The MCP module is not installed in this distribution. Rebuild with the <code>mcp</code> module to enable it." +
      "</div>"
  );
}

function loadMCPConfig() {
  jQuery
    .ajax({
      type: "GET",
      url: "api/v1/mcp/config",
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      mcpConfigData = data;
      mcpConfigLoaded = true;
      populateMCPConfigForm(data);
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      mcpConfigLoaded = false;
      if (isMCPModuleAbsent(jqXHR)) {
        showMCPModuleAbsent();
        return;
      }
      globalNotifyError(jqXHR.responseText);
    });
}

function populateMCPConfigForm(config) {
  $("#mcpEnabled").val(config.enabled ? "true" : "false");
  $("#mcpAllowReads").prop("checked", config.allowReads !== false);
  $("#mcpAllowInsert").prop("checked", config.allowInsert === true);
  $("#mcpAllowUpdate").prop("checked", config.allowUpdate === true);
  $("#mcpAllowDelete").prop("checked", config.allowDelete === true);
  $("#mcpAllowSchemaChange").prop("checked", config.allowSchemaChange === true);

  renderMCPUserList(config.allowedUsers || ["root"]);
  updateMCPConnectionInfo();
}

function renderMCPUserList(users) {
  var html = "";
  for (var i = 0; i < users.length; i++) {
    html +=
      '<span class="badge me-1 mb-1" style="background-color: var(--color-brand);">' +
      escapeHtml(users[i]) +
      ' <a href="#" class="mcp-remove-user text-white ms-1" data-username="' +
      escapeHtml(users[i]) +
      '"><i class="fa fa-times" style="font-size: 0.7rem;"></i></a></span>';
  }
  $("#mcpUserList").html(html);
}

$(document).on("click", ".mcp-remove-user", function (e) {
  e.preventDefault();
  removeMCPUser($(this).data("username"));
});

function addMCPUser() {
  var username = $("#mcpNewUser").val().trim();
  if (!username) return;

  var users = getMCPUsers();
  if (users.indexOf(username) === -1) {
    users.push(username);
    renderMCPUserList(users);
  }
  $("#mcpNewUser").val("");
}

function removeMCPUser(username) {
  var users = getMCPUsers();
  users = users.filter(function (u) {
    return u !== username;
  });
  if (users.length === 0) users = ["root"];
  renderMCPUserList(users);
}

function getMCPUsers() {
  var users = [];
  $("#mcpUserList .badge").each(function () {
    var text = $(this).clone().children().remove().end().text().trim();
    if (text) users.push(text);
  });
  return users;
}

function saveMCPConfig() {
  var config = {
    enabled: $("#mcpEnabled").val() === "true",
    allowReads: true,
    allowInsert: $("#mcpAllowInsert").is(":checked"),
    allowUpdate: $("#mcpAllowUpdate").is(":checked"),
    allowDelete: $("#mcpAllowDelete").is(":checked"),
    allowSchemaChange: $("#mcpAllowSchemaChange").is(":checked"),
    allowedUsers: getMCPUsers(),
  };

  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/mcp/config",
      data: JSON.stringify(config),
      contentType: "application/json",
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      mcpConfigData = data;
      globalNotify("MCP Configuration", "Configuration saved successfully", "success");
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      if (isMCPModuleAbsent(jqXHR)) {
        showMCPModuleAbsent();
        return;
      }
      globalNotifyError(jqXHR.responseText);
    });
}

function onMcpAuthMethodChange() {
  var method = $("#mcpAuthMethod").val();
  if (method === "apitoken") {
    $("#mcpTokenSelect").show();
    loadApiTokensForMCP();
  } else {
    $("#mcpTokenSelect").hide();
  }
  updateMCPConnectionInfo();
}

function loadApiTokensForMCP() {
  jQuery
    .ajax({
      type: "GET",
      url: "api/v1/server/api-tokens",
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      var select = $("#mcpTokenSelect");
      select.find("option:not(:first)").remove();
      var tokens = data.result || [];
      for (var i = 0; i < tokens.length; i++) {
        select.append(
          '<option value="' + escapeHtml(tokens[i].token) + '">' +
          escapeHtml(tokens[i].name) + " (" + escapeHtml(tokens[i].token) + ")" +
          "</option>"
        );
      }
    });
}

function updateMCPConnectionInfo() {
  var host = window.location.hostname;
  var port = window.location.port || "2480";
  var url = window.location.protocol + "//" + host + ":" + port + "/api/v1/mcp";

  var authHeader;
  if ($("#mcpAuthMethod").val() === "apitoken") {
    var selectedToken = $("#mcpTokenSelect").val();
    if (selectedToken)
      authHeader = "Bearer <paste-your-full-token-here>";
    else
      authHeader = "Bearer <paste-your-api-token-here>";
  } else {
    authHeader = globalBasicAuth || "Basic <base64(username:password)>";
  }

  // Claude Desktop format (uses npx mcp-remote bridge)
  var desktopConfig = {
    mcpServers: {
      arcadedb: {
        command: "npx",
        args: [
          "mcp-remote",
          url,
          "--header",
          "Authorization: " + authHeader
        ]
      }
    }
  };

  // Claude Code / Cursor format (direct Streamable HTTP)
  var codeConfig = {
    mcpServers: {
      arcadedb: {
        url: url,
        type: "http",
        headers: {
          Authorization: authHeader
        }
      }
    }
  };

  $("#mcpConfigDesktop").text(JSON.stringify(desktopConfig, null, 2));
  $("#mcpConfigCode").text(JSON.stringify(codeConfig, null, 2));
}

function copyMCPConfig(elementId) {
  var text = $("#" + elementId).text();
  copyTextToClipboard(text)
    .then(function () {
      globalNotify("Copied", "MCP configuration copied to clipboard", "success");
    })
    .catch(function () {
      globalNotify("Error", "Failed to copy to clipboard", "danger");
    });
}

document.addEventListener("DOMContentLoaded", function (event) {
  $('a[data-toggle="tab"], a[data-bs-toggle="tab"]').on("shown.bs.tab", function (e) {
    var activeTab = this.id;
    if (activeTab == "tab-server-sessions-sel") {
      loadServerSessions();
    } else if (activeTab == "tab-server-queries-sel") {
      loadRunningQueries();
    } else if (activeTab == "tab-server-events-sel") {
      getServerEvents();
    } else if (activeTab == "tab-server-backup-sel") {
      if (!backupConfigLoaded) {
        loadBackupConfig();
      }
    } else if (activeTab == "tab-server-mcp-sel") {
      if (!mcpConfigLoaded) {
        loadMCPConfig();
      }
    }
  });

  $(document).on("click", ".running-query-terminate", function () {
    terminateRunningQuery($(this).attr("data-id"));
  });

  $("#serverEventsFile").change(function () {
    getServerEvents($("#serverEventsFile").val());
  });

  $("#serverEventsType").change(function () {
    filterServerEvents();
  });
  $("#serverEventsComponent").change(function () {
    filterServerEvents();
  });
  $("#serverEventsDb").change(function () {
    filterServerEvents();
  });

  let serverRefreshTimeoutInSecs = globalGetCookie("serverRefreshTimeoutInSecs");
  if (serverRefreshTimeoutInSecs == null) serverRefreshTimeoutInSecs = 0;
  $("#serverRefreshTimeout").val(serverRefreshTimeoutInSecs);
});

/** Copies the server's instance id (shown on the Summary tab) to the clipboard. */
function copyInstanceId(button) {
  var id = $("#summInstanceId").text();
  if (!id) return;
  var done = function () {
    var icon = $(button).find("i");
    icon.removeClass("fa-copy").addClass("fa-check");
    setTimeout(function () { icon.removeClass("fa-check").addClass("fa-copy"); }, 1500);
  };
  // last resort is a prompt, not a toast: the id is a value the user may want to copy by hand
  copyTextToClipboard(id).then(done, function () { window.prompt("Instance ID", id); });
}
