# HTTP handlers
A: matches.go, timeline.go, stats.go. B: events.go. C: score.go. D: health.go. Each owner adds tests and exposes handlers for Module A to wire. Use server.WriteJSON/WriteError. Avoid an import cycle: server registers injected http.Handler values and does not import handlers.
