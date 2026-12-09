// beam.js -- the beam page's live waterfall.
//
// kotekan's IncoherentBeamSearch writes the samples of the last seconds,
// binned for a display, to a peek-held buffer once per search pass; every
// frame is the whole image.  choco serves the rows after a given row
// number (/incoherent/waterfall?after=), so this script asks a few times a
// second for what it has not drawn yet and misses no row as long as it
// asks more often than the image is long (20 s).  When it could not (the
// tab slept, the network stalled), the jump in the row numbers is drawn
// as a line and counted on the page.
//
// Rows arrive in bursts of a pass (8 rows); they are drawn at their own
// rate, one row of pixels per row, a few rows behind the newest, so the
// picture moves steadily.  Frequency runs across, time down, the newest
// row at the top.  A value is the bin's sum in sigma; a masked bin is
// drawn darker and a bin with no data is left blank.
(function () {
    "use strict";

    var box = document.getElementById("beam-waterfall");
    if (!box) return;
    var ROOT = (document.querySelector('meta[name="choco-root"]') || {}).content || "";
    var canvas = box.querySelector(".beam-frame canvas");
    var ctx = canvas.getContext("2d");
    var stateEl = box.querySelector(".beam-state");
    var clockEl = box.querySelector(".beam-clock");
    var missedEl = box.querySelector(".beam-missed");
    var freqEl = box.querySelector(".beam-axis");
    var timeEl = box.querySelector(".beam-time");

    var POLL_MS = +box.dataset.pollMs || 300;
    var RETRY_MS = 3000;
    var SHOWN = 600;        // rows on the screen (25 s at 42 ms a row)
    var LEAD = 16;          // rows held back so the scroll does not wait for a poll
    var GAP = [179, 54, 46];

    // The colour scales and the normalizations the page offers; the first
    // of each is the default and the choices are kept in the browser.  A
    // normalization gives a value its place on the scale, from the unmasked
    // bins on the screen:
    //   histogram  the fraction of the bins that are below the value, so
    //              the colours are spread evenly over the data
    //   linear     between the 0.5th and the 99.5th percentile
    //   log        from the 0.5th percentile to the largest value, the low
    //              end stretched (log of 1 to 10)
    //   fixed      -2 to +6 sigma whatever the data, so a colour is the
    //              same value at all times
    var SCALES = {
        afmhot: [[0, 0, 0], [128, 0, 0], [255, 128, 0], [255, 255, 128], [255, 255, 255]],
        inferno: [[0, 0, 4], [31, 12, 72], [85, 15, 109], [136, 34, 106], [186, 54, 85],
                  [227, 89, 51], [249, 140, 10], [249, 201, 50], [252, 255, 164]]
    };
    var NORMS = ["histogram", "linear", "log", "fixed"];
    var FIXED = [-16, 48];  // the fixed normalization's ends, in 1/8 sigma
    var RELUT_ROWS = 24;    // rows drawn between two reckonings of the scale (1 s)
    var scaleEl = box.querySelector(".beam-scale");
    var normEl = box.querySelector(".beam-norm");
    var maskedEl = box.querySelector(".beam-masked");   // brightness of a masked bin, in percent
    var lowEl = box.querySelector(".beam-low");
    var highEl = box.querySelector(".beam-high");
    var keyEl = box.querySelector(".beam-key canvas");
    var counts = new Float64Array(256);     // of each int8 value in `held`
    var held = [];          // the rows on the screen, oldest first; the histogram counts them
    var sinceLut = Infinity;

    function colour(stops, t, out, o) {
        t *= stops.length - 1;
        var n = Math.min(Math.floor(t), stops.length - 2), a = t - n;
        for (var k = 0; k < 3; k++) out[o + k] = stops[n][k] + (stops[n + 1][k] - stops[n][k]) * a;
        out[o + 3] = 255;
    }

    // One colour per int8 entry.  An entry is twice the bin's value (in
    // 1/8 sigma) plus 1 when the bin is masked: a masked bin takes the colour
    // its value would have, darkened as the page's slider says (from black
    // to no darkening), and is not in the histogram.
    // -128, a bin without a value, stays a blank (transparent) pixel.
    var LUT = new Uint8ClampedArray(256 * 4);
    function setLut() {
        var stops = SCALES[scaleEl.value] || SCALES.afmhot;
        var norm = normEl.value, total = 0, below = 0, v;
        var low = FIXED[0], high = FIXED[1];
        for (v = -63; v <= 63; v++) total += counts[(2 * v) & 255];
        if (norm !== "fixed" && total) {
            var seen = 0, top = -63;
            low = high = null;
            for (v = -63; v <= 63; v++) {
                seen += counts[(2 * v) & 255];
                if (low === null && seen >= 0.005 * total) low = v;
                if (high === null && seen >= 0.995 * total) high = v;
                if (counts[(2 * v) & 255] > 0) top = v;
            }
            if (norm === "log") high = top;
            if (high <= low) high = low + 1;
        }
        var ends = norm !== "histogram";
        lowEl.textContent = ends ? sigma(low) : "low";
        highEl.textContent = ends ? sigma(high) : "high";
        for (v = -63; v <= 63; v++) {
            var n = counts[(2 * v) & 255], o = ((2 * v) & 255) * 4, g = ((2 * v + 1) & 255) * 4;
            var t = Math.min(Math.max((v - low) / (high - low), 0), 1);
            if (norm === "log") t = Math.log(1 + 9 * t) / Math.LN10;
            else if (norm === "histogram") t = total ? (below + n / 2) / total : (v + 63) / 126;
            colour(stops, t, LUT, o);
            for (var k = 0; k < 3; k++) LUT[g + k] = maskedEl.value / 100 * LUT[o + k];
            LUT[g + 3] = 255;
            below += n;
        }
        sinceLut = 0;
    }
    function sigma(v) {
        return (v < 0 ? "−" : "+") + Math.abs(v / 8).toFixed(1) + "σ";
    }
    function count(data, sign) {
        for (var c = 0; c < data.length; c++) counts[data[c]] += sign;
    }
    function hold(rows) {
        for (var r = 0; r < rows.length; r++) {
            if (!rows[r].gap) count(rows[r].data, 1);
            held.push(rows[r]);
        }
        while (held.length > SHOWN) {
            var gone = held.shift();
            if (!gone.gap) count(gone.data, -1);
        }
        sinceLut += rows.length;
        if (sinceLut >= RELUT_ROWS) setLut();
    }
    (function () {
        function choice(el, names, key, after) {
            var kept = null;
            try { kept = localStorage.getItem(key); } catch (e) {}
            names.forEach(function (name, i) {
                var o = document.createElement("option");
                o.value = o.textContent = name;
                o.selected = names.indexOf(kept) >= 0 ? name === kept : i === 0;
                el.appendChild(o);
            });
            el.addEventListener("change", function () {
                try { localStorage.setItem(key, el.value); } catch (e) {}
                after();
            });
        }
        function key() {
            var kctx = keyEl.getContext("2d"), img = kctx.createImageData(keyEl.width, 1);
            for (var x = 0; x < keyEl.width; x++)
                colour(SCALES[scaleEl.value], x / (keyEl.width - 1), img.data, x * 4);
            kctx.putImageData(img, 0, 0);
        }
        choice(scaleEl, Object.keys(SCALES), "chocoBeamScale", function () { key(); setLut(); paint(held); });
        choice(normEl, NORMS, "chocoBeamNorm", function () { setLut(); paint(held); });
        try {
            var level = parseFloat(localStorage.getItem("chocoBeamMasked"));
            if (level >= 0 && level <= 100) maskedEl.value = level;
        } catch (e) {}
        maskedEl.addEventListener("input", function () {
            try { localStorage.setItem("chocoBeamMasked", maskedEl.value); } catch (e) {}
            setLut();
            paint(held);
        });
        key();
    })();

    var columns = 0;        // of the image; set by the first reply
    var rowS = 0;           // seconds per row
    var last = null;        // number of the newest row received
    var queue = [];         // rows received and not yet drawn: {n, data} or {gap}
    var missed = 0;         // rows that were gone before they were asked for
    var clock = null;       // unix time at which row 0 would start, when kotekan's time is known
    var drawn = null;       // number of the newest row on the screen

    function label(parent, text, style) {
        var span = document.createElement("span");
        span.textContent = text;
        for (var k in style) span.style[k] = style[k];
        parent.appendChild(span);
    }

    function buildAxes() {
        freqEl.textContent = "";
        timeEl.textContent = "";
        var low = parseFloat(box.dataset.lowMhz), width = parseFloat(box.dataset.columnMhz);
        if (isFinite(low) && width > 0) {
            var span = columns * width, step = span > 800 ? 100 : span > 300 ? 50 : 20;
            for (var f = Math.ceil(low / step) * step; f <= low + span; f += step)
                label(freqEl, f + (f + step > low + span ? " MHz" : ""),
                      {left: ((f - low) / span * 100) + "%"});
        }
        for (var s = 0; s <= SHOWN * rowS; s += 5)
            label(timeEl, s ? "−" + s + " s" : "now", {top: (s / rowS / SHOWN * 100) + "%"});
    }

    function setColumns(n, seconds) {
        if (n === columns && seconds === rowS) return;
        columns = n;
        rowS = seconds;
        canvas.width = columns;
        canvas.height = SHOWN;
        queue = [];
        drawn = null;
        held = [];
        counts.fill(0);
        sinceLut = Infinity;
        buildAxes();
    }

    // Takes one reply: the rows after `last`, oldest first.
    function take(headers, buffer) {
        var first = parseInt(headers.get("X-Beam-First"), 10);
        var n = parseInt(headers.get("X-Beam-Columns"), 10);
        var newest = parseInt(headers.get("X-Beam-Newest"), 10);
        var seconds = parseFloat(headers.get("X-Beam-Row-Seconds"));
        if (!(n > 0) || !(seconds > 0) || !isFinite(first) || !isFinite(newest)
                || buffer.byteLength % n !== 0)
            throw new Error("unexpected reply (signed out?)");
        setColumns(n, seconds);
        var end = parseFloat(headers.get("X-Beam-End-Unix"));
        clock = isFinite(end) ? end - (newest + 1) * rowS : null;
        if (last !== null && newest < last) {
            // The row numbers went back: the stream started again.
            last = null;
            return;
        }
        var rows = buffer.byteLength / n;
        if (!rows) return;
        if (last !== null && first > last + 1) {
            missed += first - last - 1;
            queue.push({gap: true});
        }
        var bytes = new Uint8Array(buffer);
        for (var r = 0; r < rows; r++)
            queue.push({n: first + r, data: bytes.subarray(r * n, (r + 1) * n)});
        last = first + rows - 1;
    }

    // Moves the picture down and puts `rows` (oldest first) at the top.
    function draw(rows) {
        var k = Math.min(rows.length, SHOWN);
        rows = rows.slice(rows.length - k);
        hold(rows);
        if (k < SHOWN) {
            ctx.globalCompositeOperation = "copy";
            ctx.drawImage(canvas, 0, 0, columns, SHOWN - k, 0, k, columns, SHOWN - k);
            ctx.globalCompositeOperation = "source-over";
        }
        paint(rows);
        for (var r = k - 1; r >= 0; r--)
            if (!rows[r].gap) { drawn = rows[r].n; break; }
    }

    // Puts `rows` (oldest first) at the top of the picture.
    function paint(rows) {
        var k = rows.length;
        if (!k || !columns) return;
        var img = ctx.createImageData(columns, k), out = img.data;
        for (var r = 0; r < k; r++) {
            var row = rows[k - 1 - r], o = r * columns * 4;
            for (var c = 0; c < columns; c++, o += 4) {
                if (row.gap) {
                    out[o] = GAP[0]; out[o + 1] = GAP[1]; out[o + 2] = GAP[2]; out[o + 3] = 255;
                } else {
                    var i = row.data[c] * 4;
                    out[o] = LUT[i]; out[o + 1] = LUT[i + 1]; out[o + 2] = LUT[i + 2]; out[o + 3] = LUT[i + 3];
                }
            }
        }
        ctx.putImageData(img, 0, 0);
    }

    // Rows leave the queue at their own rate, a little faster when it is
    // long and slower when it is short, so it stays near LEAD rows; a
    // queue far beyond that (the first reply, a tab that slept) is drawn
    // at once.
    var due = 0, before = null;
    function frame(now) {
        requestAnimationFrame(frame);
        var dt = before === null ? 0 : Math.min((now - before) / 1000, 1);
        before = now;
        if (!rowS || !queue.length) { due = 0; return; }
        if (queue.length > 4 * LEAD) {
            draw(queue.splice(0, queue.length - LEAD));
            due = 0;
            return;
        }
        var speed = queue.length > 1.5 * LEAD ? 1.15 : queue.length < 0.5 * LEAD ? 0.9 : 1;
        due += dt / rowS * speed;
        var k = Math.min(Math.floor(due), queue.length);
        if (k < 1) return;
        due -= k;
        draw(queue.splice(0, k));
    }

    function pad(v) { return (v < 10 ? "0" : "") + v; }

    function showStatus() {
        if (clock !== null && drawn !== null) {
            var unix = clock + (drawn + 1) * rowS, d = new Date(unix * 1000);
            clockEl.textContent = pad(d.getUTCHours()) + ":" + pad(d.getUTCMinutes()) + ":"
                + pad(d.getUTCSeconds()) + " UTC · " + (Date.now() / 1000 - unix).toFixed(1) + " s behind";
        } else {
            clockEl.textContent = "";
        }
        missedEl.textContent = missed ? missed + " rows missed" : "";
    }

    function poll() {
        var url = ROOT + "/incoherent/waterfall" + (last !== null ? "?after=" + last : "");
        fetch(url, {cache: "no-store", credentials: "same-origin"}).then(function (resp) {
            if (!resp.ok)
                return resp.json().catch(function () { return {}; }).then(function (body) {
                    throw new Error(body.error || "HTTP " + resp.status);
                });
            return resp.arrayBuffer().then(function (buffer) { take(resp.headers, buffer); });
        }).then(function () {
            stateEl.textContent = "live";
            setTimeout(poll, POLL_MS);
        }, function (e) {
            stateEl.textContent = "no data: " + e.message;
            setTimeout(poll, RETRY_MS);
        });
    }

    poll();
    requestAnimationFrame(frame);
    setInterval(showStatus, 250);
})();
