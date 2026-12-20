(function () {
    function leggi(file) {
        return new Promise(function (ok, ko) {
            var r = new FileReader();
            r.onload = function () { ok(r.result); };
            r.onerror = function () { ko(r.error); };
            r.readAsArrayBuffer(file);
        });
    }
    function prepara(file) {
        return leggi(file).then(function (buf) {
            var blob = new Blob([buf], { type: file.type || "image/jpeg" });
            if (!/^image\/(jpeg|png|webp)$/.test(blob.type)) { return new File([blob], file.name, { type: blob.type }); }
            return new Promise(function (ok) {
                var img = new Image();
                var url = URL.createObjectURL(blob);
                img.onload = function () {
                    var s = Math.min(1, 1600 / Math.max(img.width, img.height));
                    var c = document.createElement("canvas");
                    c.width = Math.round(img.width * s);
                    c.height = Math.round(img.height * s);
                    var x = c.getContext("2d");
                    x.fillStyle = "#fff";
                    x.fillRect(0, 0, c.width, c.height);
                    x.drawImage(img, 0, 0, c.width, c.height);
                    c.toBlob(function (b) {
                        URL.revokeObjectURL(url);
                        ok(new File([b], (file.name || "foto").replace(/\.\w+$/, "") + ".jpg", { type: "image/jpeg" }));
                    }, "image/jpeg", 0.86);
                };
                img.onerror = function () {
                    URL.revokeObjectURL(url);
                    ok(new File([blob], file.name, { type: blob.type }));
                };
                img.src = url;
            });
        });
    }
    document.addEventListener("submit", function (e) {
        var form = e.target;
        if (!form || !form.querySelectorAll) { return; }
        var campi = Array.prototype.filter.call(form.querySelectorAll('input[type="file"]'), function (i) { return i.files && i.files.length; });
        if (!campi.length) { return; }
        e.preventDefault();
        var pulsante = e.submitter;
        var testo = pulsante ? pulsante.textContent : "";
        if (pulsante) { pulsante.disabled = true; pulsante.textContent = "Caricamento…"; }
        function fine(messaggio) {
            if (pulsante) { pulsante.disabled = false; pulsante.textContent = testo; }
            var p = document.createElement("p");
            p.className = "flash";
            p.textContent = messaggio;
            form.insertBefore(p, form.firstChild);
        }
        var dati;
        try { dati = new FormData(form, pulsante); } catch (err) { dati = new FormData(form); }
        Promise.all(campi.map(function (inp) {
            return Promise.all(Array.prototype.map.call(inp.files, prepara)).then(function (nuovi) {
                dati.delete(inp.name);
                nuovi.forEach(function (n) { dati.append(inp.name, n, n.name); });
            });
        })).then(function () {
            return fetch(form.action || location.href, { method: (form.method || "POST").toUpperCase(), body: dati, credentials: "same-origin" });
        }).then(function (r) {
            if (r.redirected) { window.location.href = r.url; return; }
            if (!r.ok) { fine("Non sono riuscito a caricare la foto. Riprova."); return; }
            r.text().then(function (t) { document.open(); document.write(t); document.close(); });
        }).catch(function () {
            fine("Non sono riuscito a leggere la foto. Riprova con un'altra.");
        });
    }, true);
})();
