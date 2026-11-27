/* Reefer Watch dashboard: renders the JSON snapshot pushed by the server once a second. */
(function () {
  "use strict";

  var COLORS = { ok: "#2f7d5c", watch: "#b98200", at_risk: "#cf5a17", breach: "#b3261e", delivered: "#7a8482" };
  var STATUS_TEXT = { ok: "Inside budget", watch: "Watch", at_risk: "At risk", breach: "Budget used up", delivered: "Delivered" };
  var $ = function (id) { return document.getElementById(id); };
  var esc = function (v) {
    return String(v === null || v === undefined ? "" : v).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  };
  var num = function (v, digits) { return typeof v === "number" ? v.toFixed(digits === undefined ? 0 : digits) : "-"; };
  var mins = function (v) { return typeof v === "number" ? Math.round(v) + " min" : "-"; };

  var map = null, markers = {}, trails = {}, fitted = false;
  if (window.L) {
    map = L.map("map", { zoomControl: true }).setView([12.9, 78.4], 7);
    L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
      maxZoom: 18, attribution: "&copy; OpenStreetMap contributors"
    }).addTo(map);
    fetch("/api/zones").then(function (r) { return r.json(); }).then(function (data) {
      data.zones.forEach(function (z) {
        var store = z.type === "cold_store";
        L.circle([z.lat, z.lon], {
          radius: Math.max(z.radius_m, 2500), color: store ? "#1a8a9a" : "#1f4e79",
          weight: 2, fillOpacity: 0.12, dashArray: store ? "4 4" : null
        }).addTo(map).bindTooltip(z.name + " (" + z.type.replace("_", " ") + ", sample)");
      });
    });
  } else {
    $("map").innerHTML = '<p class="empty" style="padding:12px">Map library did not load (offline?). The cards and alerts still update.</p>';
  }

  function renderMap(snap) {
    if (!map) { return; }
    var bounds = [];
    snap.trucks.forEach(function (t) {
      if (typeof t.lat !== "number") { return; }
      var color = COLORS[t.status] || COLORS.ok;
      var m = markers[t.truck_id];
      if (!m) {
        m = markers[t.truck_id] = L.circleMarker([t.lat, t.lon], { radius: 9, weight: 2, color: "#fff", fillOpacity: 1 })
          .addTo(map).bindTooltip("", { permanent: true, direction: "right", offset: [10, 0] });
      }
      m.setLatLng([t.lat, t.lon]).setStyle({ fillColor: color });
      m.setTooltipContent(esc(t.truck_id) + " &middot; " + num(t.budget_left_min) + " min left");
      var pts = snap.trails[t.truck_id] || [];
      if (!trails[t.truck_id]) { trails[t.truck_id] = L.polyline([], { weight: 3, opacity: 0.55 }).addTo(map); }
      trails[t.truck_id].setLatLngs(pts).setStyle({ color: color });
      bounds.push([t.lat, t.lon]);
    });
    if (!fitted && bounds.length > 1) { map.fitBounds(bounds, { padding: [60, 60] }); fitted = true; }
  }

  function card(t) {
    var pct = Math.max(0, Math.min(100, t.budget_left_pct || 0));
    var slope = t.temp_slope_c_per_min || 0;
    var trend = slope > 0.02 ? "rising " + slope.toFixed(2) + " C/min" : slope < -0.02 ? "falling" : "steady";
    var over = t.cabin_temp_c > t.limit_high_c || t.cabin_temp_c < t.limit_low_c;
    var verdict = t.status === "delivered" ? '<div class="verdict">Delivered at ' + esc(t.dest_name) + "</div>"
      : t.arrives_inside_budget ? '<div class="verdict yes">Arrives inside budget: yes</div>'
      : '<div class="verdict no">Arrives inside budget: no' +
        (t.nearest_cold_store ? " &middot; nearest cold store " + esc(t.nearest_cold_store) + ", " + num(t.nearest_cold_store_km) + " km" : "") + "</div>";
    return '<div class="card ' + esc(t.status) + '">' +
      '<div class="top"><span class="id">' + esc(t.truck_id) + '</span><span class="pill ' + esc(t.status) + '">' + esc(STATUS_TEXT[t.status] || t.status) + "</span></div>" +
      '<div class="prod">' + esc(t.product_label) + " &middot; " + esc(t.shipment_id) + " &middot; to " + esc(t.dest_name) + "</div>" +
      '<div class="budget"><div class="label"><span>Budget left</span><b>' + num(t.budget_left_min) + " of " + num(t.budget_total_min) + " min</b></div>" +
      '<div class="bar"><i style="width:' + pct + '%"></i></div></div>' +
      '<div class="facts">' +
      "<div class=\"wide\"><span>Cabin</span><b" + (over ? ' class="bad"' : "") + ">" + num(t.cabin_temp_c, 1) + " C, " + trend + "</b></div>" +
      "<div><span>Door</span><b" + (t.door_open ? ' class="bad"' : "") + ">" + (t.door_open ? "open" : "closed") + "</b></div>" +
      "<div><span>Compressor</span><b>" + num(t.compressor_a, 1) + " A</b></div>" +
      "<div><span>Out of range</span><b>" + mins(t.minutes_out_of_range) + "</b></div>" +
      "<div><span>ETA</span><b>" + mins(t.eta_min) + "</b></div>" +
      "<div><span>Runs out in</span><b>" + (typeof t.minutes_to_exhaustion === "number" ? mins(t.minutes_to_exhaustion) : "stable") + "</b></div>" +
      "<div class=\"wide\"><span>Where</span><b>" + esc(t.zone || "on the road, outside every geofence") + "</b></div>" +
      "</div>" + verdict + "</div>";
  }

  function alertRow(a) {
    var time = a.event_time ? a.event_time.substring(11, 19) : "";
    return '<div class="alert ' + esc(a.severity) + '"><div class="head"><span class="time">' + esc(time) + '</span>' +
      '<span class="truck">' + esc(a.truck_id) + '</span><span class="title">' + esc(a.title) + '</span>' +
      '<span class="origin">' + esc(a.origin) + "</span></div>" +
      '<div class="msg">' + esc(a.message) + "</div>" +
      (a.action ? '<div class="action">' + esc(a.action) + "</div>" : "") + "</div>";
  }

  function stageBox(s) {
    return '<div class="stage' + (s.rate_out > 0 ? "" : " idle") + '"><div class="name">' + esc(s.label) + '</div>' +
      '<div class="comp">' + esc(s.component) + "</div>" +
      '<div class="rate">' + num(s.rate_out, 1) + " <small>msg/s out</small></div>" +
      '<div class="total">' + s.total_out.toLocaleString() + " total</div></div>";
  }

  var lastSeen = 0;
  function render(snap) {
    lastSeen = Date.now();
    $("mode").textContent = snap.mode;
    $("scale").textContent = snap.time_scale && snap.time_scale !== 1 ? "The sample clock runs " + snap.time_scale + "x faster than real time." : "";
    if (snap.sim_ts) {
      $("clock").textContent = new Date(snap.sim_ts).toLocaleTimeString("en-GB", { timeZone: "Asia/Kolkata" }) + " IST";
    }
    $("shipCount").textContent = snap.trucks.length ? snap.trucks.length + " on the road" : "";
    if (snap.trucks.length) { $("cards").innerHTML = snap.trucks.map(card).join(""); }
    if (snap.alerts.length) { $("alerts").innerHTML = snap.alerts.map(alertRow).join(""); }
    $("stages").innerHTML = snap.stages.map(stageBox).join("");
    $("topics").innerHTML = snap.topics.map(function (t) {
      return '<span class="topic">' + esc(t.name) + " <b>" + num(t.rate, 1) + "/s</b></span>";
    }).join("");
    renderMap(snap);
  }

  function poll() {
    fetch("/api/snapshot").then(function (r) { return r.json(); }).then(render).catch(function () {});
  }
  var source = null;
  function connect() {
    if (!window.EventSource) { setInterval(poll, 1000); return; }
    source = new EventSource("/events");
    source.onmessage = function (e) { render(JSON.parse(e.data)); };
    source.onerror = function () { source.close(); setTimeout(connect, 2000); };
  }
  connect();
  setInterval(function () {
    var live = Date.now() - lastSeen < 4000;
    $("live").className = "dot" + (live ? " on" : "");
    $("liveText").textContent = live ? "live" : "waiting";
  }, 1000);
})();
