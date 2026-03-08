package gofr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	gWebsocket "github.com/gorilla/websocket"
	"go.opentelemetry.io/otel"

	"gofr.dev/pkg/gofr/websocket"
)

var (
	ErrMarshalingResponse = errors.New("error marshaling response")
	ErrConnectionNotFound = errors.New("connection not found for service")

	// ErrWebSocketClose is returned by a handler to signal the framework should close the connection cleanly.
	// Unlike other errors, this is not logged as an error — it is the intended way to terminate a handler loop.
	ErrWebSocketClose = errors.New("websocket: handler closed connection")
)

// WSOption configures a WebSocket handler registered via App.WebSocket.
type WSOption func(*wsConfig)

type wsConfig struct {
	onConnect func(*Context) error
	onClose   func(*Context)
}

// WSOnConnect registers a callback invoked once when a WebSocket connection is established,
// before the message loop begins. Returning an error aborts the connection.
func WSOnConnect(fn func(*Context) error) WSOption {
	return func(c *wsConfig) { c.onConnect = fn }
}

// WSOnClose registers a callback invoked once after the WebSocket connection message loop ends.
func WSOnClose(fn func(*Context)) WSOption {
	return func(c *wsConfig) { c.onClose = fn }
}

func (a *App) OverrideWebsocketUpgrader(wsUpgrader websocket.Upgrader) {
	a.httpServer.ws.WebSocketUpgrader.Upgrader = wsUpgrader
}

// WebSocket registers a handler function for a WebSocket route. This method allows you to define a route handler for
// WebSocket connections. It internally handles the WebSocket handshake and provides a `websocket.Connection` object
// within the handler context. User can access the underlying WebSocket connection using `ctx.GetWebsocketConnection()`.
func (a *App) WebSocket(route string, handler Handler, opts ...WSOption) {
	cfg := &wsConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	a.GET(route, func(ctx *Context) (any, error) {
		connID := ctx.Request.Context().Value(websocket.WSConnectionKey).(string)

		conn := a.httpServer.ws.GetWebsocketConnection(connID)
		if conn == nil || conn.Conn == nil {
			return nil, websocket.ErrorConnection
		}

		ctx.Request = conn

		// Use ctx.Context (not ctx) as parent to avoid creating a circular context chain,
		// since *Context implements context.Context by delegating to its own Context field.
		ctx.Context = context.WithValue(ctx.Context, websocket.WSConnectionKey, conn)

		defer a.httpServer.ws.CloseConnection(connID)

		handleWebSocketConnection(ctx, conn, handler, route, cfg)

		return nil, nil
	})
}

// AddWSService registers a WebSocket service, establishes a persistent connection, and optionally handles reconnection.
func (a *App) AddWSService(serviceName, url string, headers http.Header, enableReconnection bool, retryInterval time.Duration) error {
	conn, resp, err := gWebsocket.DefaultDialer.Dial(url, headers)
	if resp != nil {
		resp.Body.Close()
	}

	if err != nil {
		a.Logger().Errorf("Failed to establish WebSocket connection to %s: %v", url, err)

		if enableReconnection {
			a.handleReconnection(serviceName, url, headers, retryInterval)

			return nil
		}

		return err
	}

	a.container.AddConnection(serviceName, &websocket.Connection{Conn: conn})

	a.Logger().Infof("Successfully connected to WebSocket service: %s", serviceName)

	return nil
}

func (a *App) handleReconnection(serviceName, url string, headers http.Header, retryInterval time.Duration) {
	go func() {
		for {
			conn, resp, err := gWebsocket.DefaultDialer.Dial(url, headers)
			if resp != nil {
				resp.Body.Close()
			}

			if err == nil {
				a.Logger().Infof("Successfully connected to WebSocket service: %s", serviceName)

				a.container.AddConnection(serviceName, &websocket.Connection{Conn: conn})

				return
			}

			time.Sleep(retryInterval)

			a.Logger().Debugf("Reconnecting to WebSocket service: %s. Retry interval: %v", url, retryInterval)
		}
	}()
}

func handleWebSocketConnection(ctx *Context, conn *websocket.Connection, handler Handler, route string, cfg *wsConfig) {
	if cfg.onConnect != nil {
		if err := cfg.onConnect(ctx); err != nil {
			ctx.Errorf("websocket onConnect hook failed: %v", err)
			return
		}
	}

	ctx.Metrics().DeltaUpDownCounter(ctx.Context, "app_websocket_active_connections", 1, "route", route)

	baseCtx := ctx.Context

	defer func() {
		ctx.Metrics().DeltaUpDownCounter(baseCtx, "app_websocket_active_connections", -1, "route", route)

		if cfg.onClose != nil {
			cfg.onClose(ctx)
		}
	}()

	tracer := otel.GetTracerProvider().Tracer("gofr-websocket")

	for {
		// Start each message span from baseCtx so all message spans are siblings
		// and the context chain never becomes circular.
		spanCtx, span := tracer.Start(baseCtx, "websocket.message")
		ctx.Context = spanCtx

		response, err := handler(ctx)

		span.End()

		ctx.Metrics().IncrementCounter(ctx.Context, "app_websocket_messages_received", "route", route)

		if err != nil {
			if errors.Is(err, ErrWebSocketClose) {
				break
			}

			if handleWebSocketError(ctx, "error handling message", err) {
				break
			}

			continue
		}

		// nil response means the handler has no reply this cycle (e.g. push-only via WriteMessageToSocket).
		if response == nil {
			continue
		}

		message, err := serializeMessage(response)
		if err != nil {
			handleWebSocketError(ctx, "failed to serialize message", err)
			continue
		}

		if err = conn.WriteMessage(websocket.TextMessage, message); err != nil {
			handleWebSocketError(ctx, "failed to write response to websocket", err)
			break
		}

		ctx.Metrics().IncrementCounter(ctx.Context, "app_websocket_messages_sent", "route", route)
	}
}

func handleWebSocketError(ctx *Context, msg string, err error) bool {
	if err == nil {
		return false
	}

	ctx.Errorf("%s: %v", msg, err)

	// Check if the error is a WebSocket close error or if the underlying TCP connection is closed.
	// This prevents unnecessary retries and avoids an infinite loop of read/write operations on the WebSocket.
	return gWebsocket.IsCloseError(err, gWebsocket.CloseNormalClosure, gWebsocket.CloseGoingAway,
		gWebsocket.CloseAbnormalClosure) || errors.Is(err, net.ErrClosed) ||
		strings.Contains(err.Error(), "broken pipe") ||
		strings.Contains(err.Error(), "connection reset by peer")
}

func serializeMessage(response any) ([]byte, error) {
	var (
		message []byte
		err     error
	)

	switch v := response.(type) {
	case string:
		message = []byte(v)
	case []byte:
		message = v
	default:
		message, err = json.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrMarshalingResponse, err)
		}
	}

	return message, nil
}
