
        const __loadedPaths = Object.create(null);
        const __FAST_INT = {
            HtmlElements_size: 1, HtmlElements_get: 1, HtmlElements_first: 1,
            HtmlElements_last: 1, HtmlElement_select: 1, HtmlElements_select: 1
        };
        const __FAST_STR = {
            HtmlElement_text: 1, HtmlElement_html: 1, HtmlElement_attr: 1,
            HtmlElements_text: 1, HtmlElements_html: 1, HtmlElements_attr: 1
        };
        const JSBridge = {
            execFunction: function (data) {
                if (data && data.length > 0) {
                    const op = data[0];
                    if (__FAST_INT[op]) {
                        return __vbook_dom_int(op, Number(data[1]) || -1, data.length > 2 && data[2] != null ? String(data[2]) : "");
                    }
                    if (__FAST_STR[op]) {
                        return __vbook_dom_str(op, Number(data[1]) || -1, data.length > 2 && data[2] != null ? String(data[2]) : "");
                    }
                }
                const raw = __vbook_core_exec(JSON.stringify(data == null ? [] : data));
                const parsed = JSON.parse(raw);
                if (!parsed || parsed.ok !== true) {
                    throw new Error((parsed && parsed.error) ? parsed.error : "VBookCoreBridge error");
                }
                return parsed.result;
            }
        };
        globalThis.JSBridge = JSBridge;
        function load(path) {
            const key = String(path == null ? "" : path).trim().replace(/^\.\//, "").replace(/^\//, "");
            if (!key || key.toLowerCase() === "core.js" || __loadedPaths[key]) return;
            __loadedPaths[key] = true;
            const code = __nb_load(key);
            if (code) {
                const normalized = code.replace(/(^|\n)[ \t]*(?:let|const)[ \t]+/g, "$1var ");
                (0, eval)(normalized);
            }
        }
        globalThis.load = load;
    