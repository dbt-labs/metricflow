(function dsbuilder(attr) {
    // The Host field holds a host, or "host:port". Anything after it is dropped, so a host can't
    // add driver settings to the URL. A pasted "https://" is dropped too.
    var address = String(attr[connectionHelper.attributeServer] || "").trim()
        .replace(/^https?:\/\//i, "")
        .split(/[\/?#]/)[0];
    var colon = address.lastIndexOf(":");
    var host = colon < 0 ? address : address.slice(0, colon);
    var port = colon < 0 ? "" : address.slice(colon + 1);

    // connectionProperties.js makes the same test: a server on this computer is a development
    // server, on plain HTTP. `task mfsql:serve` listens on 8080.
    var local = host.toLowerCase() == "localhost" || host == "127.0.0.1";
    if (!port) {
        port = local ? "8080" : "443";
    }

    // The environment is the URL's catalog. Without one, the server uses the account's default.
    var environment = String(attr[connectionHelper.attributeDatabase] || "").trim();

    return ["jdbc:trino://" + host + ":" + port + "/" + encodeURIComponent(environment)];
})
