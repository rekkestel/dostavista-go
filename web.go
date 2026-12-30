package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

//go:embed web/index.html web/styles.css web/app.js
var webAssets embed.FS

type cachedAsset struct {
	raw         []byte
	gz          []byte
	etag        string
	contentType string
}

type WebServer struct {
	cfg       Config
	storage   *Storage
	bot       *TelegramBot
	startedAt time.Time

	mu      sync.RWMutex
	htmlDoc cachedAsset
	cssDoc  cachedAsset
	jsDoc   cachedAsset
}

func compressGzip(data []byte) []byte {
	var buf bytes.Buffer
	gw, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		return nil
	}
	_, _ = gw.Write(data)
	_ = gw.Close()
	return buf.Bytes()
}

func makeAsset(raw []byte, contentType string) cachedAsset {
	sum := sha256.Sum256(raw)
	return cachedAsset{
		raw:         raw,
		gz:          compressGzip(raw),
		etag:        `"` + hex.EncodeToString(sum[:8]) + `"`,
		contentType: contentType,
	}
}

func NewWebServer(cfg Config, storage *Storage, bot *TelegramBot) (*WebServer, error) {
	cssRaw, err := webAssets.ReadFile("web/styles.css")
	if err != nil {
		return nil, err
	}
	jsRaw, err := webAssets.ReadFile("web/app.js")
	if err != nil {
		return nil, err
	}

	ws := &WebServer{
		cfg:       cfg,
		storage:   storage,
		bot:       bot,
		startedAt: time.Now(),
		cssDoc:    makeAsset(cssRaw, "text/css; charset=utf-8"),
		jsDoc:     makeAsset(jsRaw, "application/javascript; charset=utf-8"),
	}
	if err := ws.RebuildHTML(); err != nil {
		return nil, err
	}
	return ws, nil
}

func (ws *WebServer) RebuildHTML() error {
	htmlRaw, err := webAssets.ReadFile("web/index.html")
	if err != nil {
		return err
	}
	cssRaw := ws.cssDoc.raw
	jsRaw := ws.jsDoc.raw

	refJSON, _ := json.Marshal(ws.storage.GetRefCode())

	// Inline CSS and JS into a single HTML response for 1-RTT rendering on Telegram Mini App
	htmlStr := string(htmlRaw)
	htmlStr = strings.Replace(htmlStr, `<link rel="stylesheet" href="./styles.css" />`, "<style>\n"+string(cssRaw)+"\n</style>", 1)
	initSnippet := "<script>window.__INIT_REF_CODE__=" + string(refJSON) + ";</script>\n<script>\n" + string(jsRaw) + "\n</script>"
	htmlStr = strings.Replace(htmlStr, `<script src="./app.js"></script>`, initSnippet, 1)

	asset := makeAsset([]byte(htmlStr), "text/html; charset=utf-8")

	ws.mu.Lock()
	ws.htmlDoc = asset
	ws.mu.Unlock()
	return nil
}

func serveAsset(w http.ResponseWriter, r *http.Request, asset cachedAsset, cacheControl string) {
	w.Header().Set("Content-Type", asset.contentType)
	w.Header().Set("ETag", asset.etag)
	w.Header().Set("Cache-Control", cacheControl)
	w.Header().Set("Vary", "Accept-Encoding")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	if inm := r.Header.Get("If-None-Match"); inm != "" && inm == asset.etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	if len(asset.gz) > 0 && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(asset.gz)
		}
		return
	}

	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(asset.raw)
	}
}

func (ws *WebServer) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/index.html" {
			http.NotFound(w, r)
			return
		}
		ws.mu.RLock()
		doc := ws.htmlDoc
		ws.mu.RUnlock()
		serveAsset(w, r, doc, "no-cache, must-revalidate")
	})

	mux.HandleFunc("/styles.css", func(w http.ResponseWriter, r *http.Request) {
		serveAsset(w, r, ws.cssDoc, "public, max-age=31536000, immutable")
	})

	mux.HandleFunc("/app.js", func(w http.ResponseWriter, r *http.Request) {
		serveAsset(w, r, ws.jsDoc, "public, max-age=31536000, immutable")
	})

	mux.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"ref_code": ws.storage.GetRefCode(),
			"mentor":   "Feexees",
		})
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		total, reached := ws.storage.GetStats()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":      "ok",
			"engine":      "go",
			"uptime_sec":  int(time.Since(ws.startedAt).Seconds()),
			"users":       total,
			"reached_ref": reached,
		})
	})

	mux.HandleFunc("/tg/webhook", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if ws.cfg.WebhookSecret != "" && r.Header.Get("X-Telegram-Bot-Api-Secret-Token") != ws.cfg.WebhookSecret {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var upd TGUpdate
		if err := json.Unmarshal(body, &upd); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
		go ws.bot.HandleUpdate(r.Context(), upd)
	})

	return mux
}
