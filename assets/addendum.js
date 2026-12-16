
        (function (global) {
            if (typeof Html !== "undefined" && typeof Html.clean !== "function") {
                Html.clean = function (html, tags) {
                    return __(["Html_clean", html == null ? "" : String(html), JSON.stringify(Array.isArray(tags) ? tags : [])]);
                };
            }
            if (typeof _HtmlElement === "function") {
                const __origEl = _HtmlElement;
                _HtmlElement = function (element) {
                    const obj = __origEl(element);
                    const origAttr = obj.attr;
                    obj.attr = function (name, value) {
                        if (arguments.length >= 2) {
                            __(["HtmlElement_setAttr", element, String(name), value == null ? "" : String(value)]);
                            return obj;
                        }
                        return origAttr.call(obj, name);
                    };
                    obj.removeAttr = function (name) { __(["HtmlElement_removeAttr", element, String(name)]); return obj; };
                    obj.absUrl = function (name) { return __(["HtmlElement_absUrl", element, String(name)]); };
                    obj.ownText = function () { return __(["HtmlElement_ownText", element]); };
                    obj.outerHtml = function () { return __(["HtmlElement_outerHtml", element]); };
                    obj.parent = function () { return _HtmlElement(__(["HtmlElement_parent", element])); };
                    obj.children = function () { return _HtmlElements(__(["HtmlElement_children", element])); };
                    obj.siblings = function () { return _HtmlElements(__(["HtmlElement_siblings", element])); };
                    obj.val = function () { return __(["HtmlElement_val", element]); };
                    obj.hasClass = function (name) { return Boolean(__(["HtmlElement_hasClass", element, String(name)])); };
                    obj.tagName = function (newName) {
                        if (arguments.length >= 1) {
                            __(["HtmlElement_tagName", element, String(newName)]);
                            return obj;
                        }
                        return __(["HtmlElement_tagName", element]);
                    };
                    return obj;
                };
            }
            if (typeof _HtmlElements === "function") {
                const __origEls = _HtmlElements;
                _HtmlElements = function (elements) {
                    const obj = __origEls(elements);
                    const origAttr = obj.attr;
                    obj.attr = function (name, value) {
                        if (arguments.length >= 2) {
                            __(["HtmlElements_setAttr", elements, String(name), value == null ? "" : String(value)]);
                            return obj;
                        }
                        return origAttr.call(obj, name);
                    };
                    obj.removeAttr = function (name) { __(["HtmlElements_removeAttr", elements, String(name)]); return obj; };
                    obj.outerHtml = function () { return __(["HtmlElements_outerHtml", elements]); };
                    obj.tagName = function (newName) { __(["HtmlElements_tagName", elements, String(newName)]); return obj; };
                    return obj;
                };
            }
            if (typeof _Browser === "function") {
                const __origBrowser = _Browser;
                _Browser = function (browser) {
                    const obj = __origBrowser(browser);
                    obj.waitUrl = function (urls, timeout) {
                        const patterns = Array.isArray(urls) ? JSON.stringify(urls) : urls;
                        return __(["Browser_waitUrl", browser, patterns, timeout]);
                    };
                    return obj;
                };
            }
            if (typeof _HttpGet === "function") {
                const __origHttpGet = _HttpGet;
                _HttpGet = function (url) {
                    const obj = __origHttpGet(url);
                    const opts = { method: "GET" };
                    const origHeaders = obj.headers, origParams = obj.params, origQueries = obj.queries, origTimeout = obj.timeout;
                    obj.headers = function (d) { opts.headers = d; return origHeaders.call(this, d); };
                    obj.params = function (d) { opts.queries = d; return origParams.call(this, d); };
                    obj.queries = function (d) { opts.queries = d; return origQueries.call(this, d); };
                    obj.timeout = function (t) { opts.timeout = t; return origTimeout.call(this, t); };
                    obj.url = function () { return fetch(url, opts).url; };
                    return obj;
                };
            }
            if (typeof _HttpPost === "function") {
                const __origHttpPost = _HttpPost;
                _HttpPost = function (url) {
                    const obj = __origHttpPost(url);
                    const opts = { method: "POST" };
                    const origHeaders = obj.headers, origQueries = obj.queries, origBody = obj.body, origBinary = obj.binary, origTimeout = obj.timeout;
                    obj.headers = function (d) { opts.headers = d; return origHeaders.call(this, d); };
                    obj.queries = function (d) { opts.queries = d; return origQueries.call(this, d); };
                    obj.body = function (d) { opts.body = d; return origBody.call(this, d); };
                    obj.binary = function (d, t) { opts.body = Blob.fromBase64(d, t); return origBinary.call(this, d, t); };
                    obj.timeout = function (t) { opts.timeout = t; return origTimeout.call(this, t); };
                    obj.url = function () { return fetch(url, opts).url; };
                    return obj;
                };
            }
            global.Response = Response;
            global.Blob = Blob;
            global.Html = Html;
            global.Http = Http;
            global.UserAgent = UserAgent;
            global.Log = Log;
            global.Console = Console;
            global.console = console;
            global.Engine = Engine;
            global.Script = Script;
            global.Graphics = Graphics;
            global.Qt = Qt;
            global.WebSocket = WebSocket;
            global.localStorage = localStorage;
            global.cacheStorage = cacheStorage;
            global.localConfig = localConfig;
            global.localCookie = localCookie;
            global.localDatabase = localDatabase;
            global.localBook = localBook;
            global.ai = ai;
            global.fetch = fetch;
            global.sleep = sleep;
        })(globalThis);
    