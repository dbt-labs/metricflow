(function propertiesbuilder(attr) {
    var props = {};

    // Tells the server's logs which client sent a query.
    props["source"] = "tableau-metricflow-sql";
    // The server ignores the user: the account comes from the token.
    props["user"] = "tableau";

    // connectionBuilder.js makes the same test: a server on this computer is a development server,
    // on plain HTTP. It takes no token, and Trino's driver refuses to send one without TLS.
    var address = String(attr[connectionHelper.attributeServer] || "").trim()
        .replace(/^https?:\/\//i, "")
        .split(/[\/?#]/)[0];
    var colon = address.lastIndexOf(":");
    var host = colon < 0 ? address : address.slice(0, colon);
    if (host.toLowerCase() == "localhost" || host == "127.0.0.1") {
        return props;
    }

    props["SSL"] = "true";
    // Sent as a Bearer token.
    props["accessToken"] = attr[connectionHelper.attributePassword];

    return props;
})
