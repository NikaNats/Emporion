// Stands in for signalr.min.js. Tests play the server through window.hub.
window.hub = {
    handlers: {}, starts: [], stops: 0, refreshes: 0, startError: null, clockSkew: 0, isOpen: false,
    /** The time that the server would report. */
    now() { return Date.now() + this.clockSkew; },
    send(book) { this.handlers.ReceiveOrderBook(book); },
    drop(message = "lost") {
        this.isOpen = false;
        this.closed(new Error(message));
    }
};

window.signalR = {
    LogLevel: { None: 6 },
    HubConnectionBuilder: class {
        withUrl() { return this; }
        withServerTimeout() { return this; }
        configureLogging() { return this; }
        build() {
            const hub = window.hub;
            return {
                on(name, handler) { hub.handlers[name] = handler; },
                onclose(handler) { hub.closed = handler; },
                async start() {
                    hub.starts.push(performance.now());
                    if (hub.startError) throw new Error(hub.startError);
                    hub.isOpen = true;
                },
                async stop() {
                    hub.stops++;
                    if (!hub.isOpen) return;
                    hub.isOpen = false;
                    hub.closed();
                },
                async invoke(name) {
                    if (name !== "GetServerTime") throw new Error(`Unknown method ${name}`);
                    return Math.round(hub.now());
                },
                async refreshAuthentication() { hub.refreshes++; }
            };
        }
    }
};
